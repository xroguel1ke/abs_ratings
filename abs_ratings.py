import os
import time
import requests
from bs4 import BeautifulSoup
import re, json, random, difflib, logging, urllib.parse, unicodedata
import html as html_lib
import recorder
import source_state as SST
recorder.install()  # record / replay of outside HTTP traffic (tests); a no-op without RECORD_DIR / REPLAY_DIR
import net_guard
net_guard.install(os.getenv('ABS_URL', ''))  # network outages: wait for the host instead of 'not found' + strike (user 2026-11-24)
import source_health as SH
from abs_series import name_key, plain_key, append_jsonl  # F97 / F99: one person key for every name comparison (abs_series imports nothing from here)
import missing_series as MS
import embed_new as EN  # user decision 2026-12-06: metadata into the audio files of new books (EMBED_NEW_BOOKS)
import threading, queue as _queue_mod
from concurrent.futures import ThreadPoolExecutor
import atexit
from datetime import datetime, timezone, timedelta
from collections import defaultdict

# ================= PARALLEL BOOKS (thread safety) =================
WORKERS = max(1, int(os.getenv('WORKERS', 3)))  # books processed at the same time; requests stay 1 per host
IO_LOCK = threading.RLock()       # every read-modify-write of a shared state file / dict that is also dumped
_TL = threading.local()           # per-thread: current item log, last search evidence, lookup hit counts, stats, log buffer
_HOST_LOCKS, _THROTTLE_LOCKS = {}, {}

class _TLDict:
    """A dict that is separate for every thread (LAST_MATCH, LOOKUP_HITS): code keeps using it like the old global dict."""
    def __init__(self, name, default=None): self._n, self._d = name, default or {}
    def _get(self):
        d = getattr(_TL, self._n, None)
        if d is None: d = dict(self._d); setattr(_TL, self._n, d)
        return d
    def __getitem__(self, k): return self._get()[k]
    def __setitem__(self, k, v): self._get()[k] = v
    def __contains__(self, k): return k in self._get()
    def __iter__(self): return iter(self._get())
    def __len__(self): return len(self._get())
    def __bool__(self): return bool(self._get())
    def get(self, k, d=None): return self._get().get(k, d)
    def clear(self): self._get().clear()
    def update(self, *a, **kw): self._get().update(*a, **kw)
    def keys(self): return self._get().keys()
    def items(self): return self._get().items()
    def copy(self): return dict(self._get())

class _Stats(dict):
    """Run counters: every worker counts in its own dict (no lost '+= 1'), merge() adds them up after the workers finished.
    Flags shared by all workers (aborted_ratelimit) live in the main dict."""
    SHARED = {'aborted_ratelimit'}
    def _local(self):
        return getattr(_TL, 'stats', None)
    def __getitem__(self, k):
        loc = self._local()
        if loc is None or k in self.SHARED: return dict.__getitem__(self, k)
        return loc.get(k, 0)
    def __setitem__(self, k, v):
        loc = self._local()
        if loc is None or k in self.SHARED: dict.__setitem__(self, k, v)
        else: loc[k] = v
    def get(self, k, d=None):
        loc = self._local()
        if loc is None or k in self.SHARED: return dict.get(self, k, d)
        return loc.get(k, d if d is not None else 0)
    def merge(self, loc):
        with IO_LOCK:
            for k, v in loc.items():
                if isinstance(v, (int, float)) and not isinstance(v, bool): dict.__setitem__(self, k, dict.get(self, k, 0) + v)

def _host_serialized(orig):
    """At most ONE request in flight per host, whatever thread sends it (wraps requests.Session.request)."""
    def request(self, method, url, *a, **kw):
        host = urllib.parse.urlsplit(str(url)).hostname or ''
        lock = _HOST_LOCKS.setdefault(host, threading.Lock())
        with lock: return orig(self, method, url, *a, **kw)
    request._host_serialized = True
    return request
if not getattr(requests.Session.request, '_host_serialized', False):
    requests.Session.request = _host_serialized(requests.Session.request)

class _BookLogRouter(logging.Handler):
    """Forwards records to the real handlers; inside a worker the records of one book are buffered and written as one block."""
    def __init__(self, handlers):
        super().__init__(); self.real = handlers
    def emit(self, record):
        buf = getattr(_TL, 'logbuf', None)
        if buf is not None and not getattr(record, 'now', False): buf.append(record); return
        for h in self.real: h.handle(record)  # 'now' records (pauses) are written at once, also from a worker (user 2026-11-15)
    def flush_book(self):
        buf = getattr(_TL, 'logbuf', None)
        if not buf: return
        _TL.logbuf = []
        with IO_LOCK:
            # '(n/total)' = books FINISHED so far (in queue order the workers finish out of order: 174, 214, 135 ... made the progress jump)
            for r in buf:
                if isinstance(r.msg, str) and (m := re.match(r'^\((\d+)/(\d+)\)', r.msg)):
                    BOOKS_DONE[0] += 1
                    rest = re.sub(r'^ \[ETA: [^\]]*\]', lambda _: f" [ETA: {eta_text(BOOKS_DONE[0], int(m.group(2)))}]", r.msg[m.end():])
                    r.msg = f"({BOOKS_DONE[0]}/{m.group(2)})" + rest
                    break
            for r in buf:
                for h in self.real: h.handle(r)
LOG_ROUTER = None

def log_pause(book, why, seconds):
    """A long wait is logged AT ONCE (not with the book's buffered block), with the time it ends: a scan that seems to hang is explained."""
    until = (datetime.now() + timedelta(seconds=seconds)).strftime('%H:%M:%S')
    logging.warning(f"⏸️ PAUSE {seconds:.0f}s until {until} - {why}" + (f" (book: '{book}')" if book else ''), extra={'now': True})
BOOKS_DONE = [0]  # finished books of the current run_books() (progress numbering with parallel workers)
RUN_T0 = [None]   # start of the current run_books()
DONE_TS = __import__('collections').deque(maxlen=150)  # finish times of the last books (rolling speed)

def eta_text(done, total):
    """Remaining time from the books FINISHED so far. Was: elapsed / queue index at the START of a book - with parallel workers the
    index is the queue position (an author group with index 1230 runs early), so the ETA jumped between 4 s and 40 h. Now: speed of
    the last 150 finished books (a slow phase - Goodreads cool-down, many searches - shows up quickly), blended with the run average."""
    now = time.time()
    DONE_TS.append(now)
    if not RUN_T0[0] or done < 3: return '…'
    overall = done / max(1.0, now - RUN_T0[0])
    rate = overall
    if len(DONE_TS) >= 20 and DONE_TS[-1] > DONE_TS[0]:
        rate = 0.7 * ((len(DONE_TS) - 1) / (DONE_TS[-1] - DONE_TS[0])) + 0.3 * overall
    return format_time(max(0, total - done) / rate) if rate > 0 else '…'


# ================= CONFIGURATION =================
def clean_env(value, allowed):
    """Remove invisible characters that sneak in via copy & paste (zero-width spaces, line breaks, quotes...)."""
    raw = os.getenv(value, '') or ''
    cleaned = re.sub(f'[^{allowed}]', '', raw)
    return cleaned, len(raw) - len(cleaned)

ABS_URL, _URL_REMOVED = clean_env('ABS_URL', r'A-Za-z0-9:/._\-\[\]%')
ABS_URL = ABS_URL.rstrip('/')
# speed 2026-11-15: the per-host lock is for the rate-limited sources; the user's own ABS server takes the workers' requests in parallel
# (the book step spent most of its 12 min waiting for this lock: ~3 ABS requests per book, one at a time)
if (_abs_host := urllib.parse.urlsplit(ABS_URL).hostname):
    _HOST_LOCKS[_abs_host] = threading.BoundedSemaphore(int(os.getenv('ABS_PARALLEL', '6') or 1))  # 2026-11-16: 6 (series task loading)
API_TOKEN, _TOKEN_REMOVED = clean_env('API_TOKEN', r'A-Za-z0-9._\-')  # JWT: only these characters
LIBRARY_IDS = [l.strip() for l in os.getenv('LIBRARY_IDS', '').replace(';', ',').split(',') if l.strip()]  # F347: ';' as in the web UI

# DATA_DIR: where history, caches, logs and reports live (the container sets it to /config).
SCRIPT_DIR = os.getenv('DATA_DIR') or os.path.dirname(os.path.abspath(__file__))
LOG_DIR = os.path.join(SCRIPT_DIR, "logs")
REPORT_DIR = os.path.join(SCRIPT_DIR, "reports")
HISTORY_FILE = os.path.join(SCRIPT_DIR, "rating_history.json")
FAILED_FILE = os.path.join(SCRIPT_DIR, "failed_history.json")
RECHECK_FILE = os.path.join(SCRIPT_DIR, "recheck_history.json")  # key -> UTC time of an early re-check
GR_CACHE_FILE = os.path.join(SCRIPT_DIR, "goodreads_cache.json")  # key -> Goodreads book URL
RUN_ID = os.getenv('RUN_ID') or datetime.now().strftime('%Y%m%d-%H%M%S')  # the web UI passes its own id
RESULTS_FILE = os.path.join(SCRIPT_DIR, "results.json")      # last result per book (status, reason, log excerpt)
OVERRIDES_FILE = os.path.join(SCRIPT_DIR, "overrides.json")  # manual fixes from the web UI: asin, goodreads, ignore
ONLY_ITEMS = [x.strip() for x in os.getenv('ONLY_ITEMS', '').split(',') if x.strip()]  # 'libid_itemid' -> single-book mode
EMBED_NEW_BOOKS = os.getenv('EMBED_NEW_BOOKS', 'true').lower() == 'true'  # web UI switch (user 2026-12-06): embed new books' metadata into their files
QUICK_RUN = os.getenv('QUICK_RUN', 'false').lower() == 'true'  # set by the web UI for quick-mode runs (new books) - the only runs that embed
FOLLOW_UP_TASKS = os.getenv('FOLLOW_UP_TASKS', 'false').lower() == 'true'  # a selection run (dashboard 'only new'): series task + missing volumes after it
ABS_BACKUP = os.getenv('ABS_BACKUP', 'false').lower() == 'true'  # create an ABS backup before a real run
ABS_BACKUP_HOURS = float(os.getenv('ABS_BACKUP_HOURS', '24') or 24)  # no new backup when ABS has one younger than this
BOOK_LANGUAGES = []  # filled after LANGUAGE_MAP (below): languages the library holds; an Audible product in another language is never taken
MISSING_SERIES = os.getenv('MISSING_SERIES', 'true').lower() == 'true'  # report missing volumes of the library's series (reports/missing_in_series.json)
MISSING_NOVELLAS = os.getenv('MISSING_NOVELLAS', 'false').lower() == 'true'
SERIES_BOOKS = {}  # (lib, series name lower) -> [{'num', 'title', 'asin', 'lang', 'author'}] from the listing
GENRE_MAX = int(os.getenv('GENRE_MAX', '6') or 0)  # user 2026-11-15: at most 10 genres per book, rare single-book genres go (0 = off)
GENRE_CLEANUP = os.getenv('GENRE_CLEANUP', 'true').lower() == 'true'  # one spelling per genre, no number-only / foreign-script genres (abs_series.normalize_genres)
REMOVE_ROLE_CREDITS = os.getenv('REMOVE_ROLE_CREDITS', 'true').lower() == 'true'  # only real authors: remove 'X - illustrator', 'Y - translator', ...
REMOVE_EMPTY_AUTHORS = os.getenv('REMOVE_EMPTY_AUTHORS', 'true').lower() == 'true'  # delete ABS author objects with 0 books
ROLE_NAMES_FILE = os.path.join(SCRIPT_DIR, 'role_credits.json')  # names seen with a role suffix on Audible ('Kurone Mishima - illustrator')
ROLE_NAMES = set()
SERIES_ALIASES_FILE = os.path.join(SCRIPT_DIR, "series_aliases.json")  # {library: {"alias name": "series name"}} (editable)
AUD_GENRES_FILE = os.path.join(SCRIPT_DIR, "audible_genres.json")       # genres that came from Audible categories (never 'rare', genre loop 2026-11-15)
SERIES_INDEX_FILE = os.path.join(SCRIPT_DIR, "series_index.json")      # Series that exist in ABS (written by the series task)
CHANGES_FILE = os.path.join(SCRIPT_DIR, "changes.jsonl")  # Every applied change (old -> new), used by abs_undo.py
PLANNED_FILE = os.path.join(REPORT_DIR, f"planned_changes_{RUN_ID}.jsonl")  # DRY_RUN: what would have been changed
ENV_OUTPUT_FILE = os.path.join(SCRIPT_DIR, "last_run.env")

REFRESH_DAYS = int(os.getenv('REFRESH_DAYS', 90))
# audit 2026-11-28: a book with an open review entry that a run can resolve is checked again after this many days (done entries go)
REVIEW_RECHECK_DAYS = int(os.getenv('REVIEW_RECHECK_DAYS', 7))
REVIEW_RECHECK_KINDS = ('incomplete', 'chapters', 'authors', 'title', 'asin', 'too_long', 'series', 'isbn', 'hardcover')  # constant (tuple)
# user 2026-11-19: new releases (Audible release date within NEW_RELEASE_DAYS) are refreshed after NEW_RELEASE_REFRESH_DAYS instead
NEW_RELEASE = ((int(os.getenv('NEW_RELEASE_DAYS', 90)), int(os.getenv('NEW_RELEASE_REFRESH_DAYS', 10)))
               if os.getenv('NEW_RELEASE_REFRESH', 'false').lower() == 'true' else None)


_HC_REJ = {}


def hc_rejected(key, url):
    """F276: you discarded this Hardcover candidate for this book on the review list (review_decisions.json)."""
    if not url: return False
    if '_' not in _HC_REJ: _HC_REJ['_'] = rw_json(os.path.join(SCRIPT_DIR, 'review_decisions.json'), track=False) or {}
    d = _HC_REJ['_'].get(f"hardcover|{key}|{url}")
    return (d.get('action') if isinstance(d, dict) else d) == 'reject'


def rating_removed(key, src):
    """F237 (parallel review round 3): you removed this source's rating on the book page ('remove ratings') and it is not due again -
    it is neither asked nor written back (a single-book run / manual edit brought it back at once)."""
    e = (SOURCE_STATE.get(key) or {}).get(str(src).lower()) or {}
    return e.get('why') == 'rating removed by you' and not SST.is_due(e, refresh_for(key))

def refresh_for(key):
    """REFRESH_DAYS, or the short interval for a new release (source_state.refresh_days_for)."""
    return SST.refresh_days_for(SOURCE_STATE.get(key), REFRESH_DAYS, NEW_RELEASE)
MAX_BATCH_SIZE = int(os.getenv('BATCH_SIZE', 150))
MAX_FAIL_ATTEMPTS = 5
MAX_CONSECUTIVE_RL = 3
RECOVERY_PAUSE = 60
BASE_SLEEP = float(os.getenv('SLEEP_TIMER', 0))  # Extra pause between items. Every source has its own throttle
                                                 # (MIN_INTERVAL), so 0 is safe; the pause only slows the run down.
SEARCH_PENALTY_SLEEP = float(os.getenv('SEARCH_PENALTY_SLEEP', 0))  # Optional extra pause after ASIN searches
# Minimum seconds between two requests to the same source
MIN_INTERVAL = {
    'audible_api': float(os.getenv('AUDIBLE_API_INTERVAL', 0.5)),  # per marketplace (each store is its own server)
    'audible_web': float(os.getenv('AUDIBLE_WEB_INTERVAL', 3)),
    'goodreads': float(os.getenv('GOODREADS_INTERVAL', 10)),
    'hardcover': float(os.getenv('HARDCOVER_INTERVAL', 1.1)),  # API limit: 60 requests/min, 5000/day
}
USE_AUDIBLE_API = os.getenv('USE_AUDIBLE_API', 'true').lower() == 'true'
GOODREADS_ENABLED = os.getenv('GOODREADS_ENABLED', 'true').lower() == 'true'  # false = no Goodreads requests at all
GR_BOOK_PAGES = os.getenv('GR_BOOK_PAGES', 'true').lower() == 'true'  # true = book page first (robots.txt allows it), search list as fallback
GOODREADS_PAGES_PER_RUN = int(os.getenv('GOODREADS_PAGES_PER_RUN', 3))  # book pages per run (measured: challenge after 3-7); a challenge only switches pages off
HARDCOVER_TOKEN, _ = clean_env('HARDCOVER_TOKEN', r'A-Za-z0-9._\- ')
HARDCOVER_TOKEN = re.sub(r'(?i)^\s*bearer\s+', '', HARDCOVER_TOKEN).strip()
HARDCOVER_ENABLED = os.getenv('HARDCOVER_ENABLED', 'true').lower() == 'true' and bool(HARDCOVER_TOKEN)
# own daily budget (counted locally, persisted): free plan 5000/day, paid plan 50000/day. Both 60 requests/min.
HARDCOVER_PAID = os.getenv('HARDCOVER_PAID', 'false').lower() == 'true'
HC_DAILY_LIMIT = int(os.getenv('HARDCOVER_DAILY_LIMIT') or (50000 if HARDCOVER_PAID else 5000))
SOURCE_STATE_FILE = os.path.join(SCRIPT_DIR, 'source_state.json')  # per book + source: found / missing / paused (source_state.py)
SOURCE_STATE = {}
# change monitoring: what this script wrote last (per book + field) and fields the user changed himself afterwards
LAST_WRITTEN_FILE = os.path.join(SCRIPT_DIR, 'last_written.json')   # {key: {field: {'ours': listing-style value, 'old': ...}}}
MANUAL_FIELDS_FILE = os.path.join(SCRIPT_DIR, 'manual_fields.json') # {key: {field: {'value', 'ts', 'title'}}} never overwritten again
LAST_WRITTEN, MANUAL_FIELDS = {}, {}
RUN_MODE = os.getenv('RUN_MODE', 'auto').lower()                     # auto | buildup | maintain
MAINTAIN_SAMPLE = int(os.getenv('MAINTAIN_SAMPLE', 30))              # maintenance: random due books per run (new / reverted books always)
MANUAL_LOCK_TAG = os.getenv('MANUAL_LOCK_TAG', 'false').lower() == 'true'  # also set lock_<field> when the user changed a field
WATCH_FIELDS = ('title', 'subtitle', 'asin', 'authors', 'narrators', 'series', 'publisher', 'publishedYear', 'isbn', 'language')
LOOKUP_HITS = _TLDict('lookup_hits', {'hardcover': None, 'goodreads': None, 'audible': None})  # result count of the last lookup (0 = no such book at all), per thread
HC_USAGE_FILE = os.path.join(SCRIPT_DIR, 'hardcover_usage.json')  # {'day': 'YYYY-MM-DD' (UTC), 'requests': n}
HC_CACHE_FILE = os.path.join(SCRIPT_DIR, "hardcover_cache.json")  # key -> {'id': Hardcover book id, 'slug': ...}
# Order of the sources in the rating block (unknown names are ignored, missing ones are appended)
RATING_SOURCES = ['Audible', 'Goodreads', 'Hardcover']
RATING_ORDER = [s for s in (x.strip().capitalize() for x in os.getenv('RATING_ORDER', 'audible,goodreads,hardcover').split(',')) if s in RATING_SOURCES]
RATING_ORDER = RATING_ORDER or list(RATING_SOURCES)  # only the listed sources are SHOWN in the block (all enabled ones are still asked)
RATING_ICONS = os.getenv('RATING_ICONS', 'moons').lower()        # moons | stars | circles | squares | diamonds (all with half steps)
REWRITE_RATING_SYMBOLS = os.getenv('REWRITE_RATING_SYMBOLS', 'false').lower() == 'true'  # task: rewrite the symbols of every rating block
# (full, half, empty) per symbol set; the order of the keys is the order in the web UI
RATING_SYMBOL_SETS = {'moons': ('🌕', '🌗', '🌑'), 'stars': ('★', '⯪', '☆'), 'circles': ('●', '◐', '○'), 'squares': ('■', '◧', '□'), 'diamonds': ('◆', '⬖', '◇'),
                      # colourful emoji (user 2026-11-09): emoji have no half symbol, the middle one stands for the half step
                      'yellow_stars': ('⭐', '✨', ''),  # no fitting empty yellow star: only the earned ones are shown (user 2026-11-09)
                      'hearts': ('❤️', '💗', '🤍'), 'traffic': ('🟢', '🟡', '⚪'), 'green_squares': ('🟩', '🟨', '⬜'),
                      'orange_circles': ('🟠', '🟡', '⚪')}
RATING_SYMBOL_SETS['stars_dark'] = RATING_SYMBOL_SETS['yellow_stars']  # short-lived option, same look now
RATING_LABELS = os.getenv('RATING_LABELS', 'en').lower()         # en | de
RATING_POSITION = os.getenv('RATING_POSITION', 'top').lower()    # top | bottom of the description
RATING_MIN_COUNT = int(os.getenv('RATING_MIN_COUNT', 0) or 0)    # a source with fewer ratings is not shown
RATING_LINKS = os.getenv('RATING_LINKS', 'true').lower() == 'true'  # F637 web UI switch: the line icons link to the source's book page
LABELS = {'en': {'head': 'Ratings & Infos', 'overall': 'Overall', 'performance': 'Performance', 'story': 'Story', 'rating': 'Rating'},
          'de': {'head': 'Bewertungen & Infos', 'overall': 'Gesamt', 'performance': 'Sprecher', 'story': 'Geschichte', 'rating': 'Bewertung'}}
# Audible marketplaces. ABS may have matched a book in any of them (e.g. audible.co.uk), so all are checked
# before an ASIN counts as broken. AUDIBLE_MARKETPLACES limits/orders them.
ALL_MARKETS = ['com', 'co.uk', 'ca', 'com.au', 'de', 'fr', 'it', 'es']
AUDIBLE_MARKETS = [m.strip() for m in os.getenv('AUDIBLE_MARKETPLACES', ','.join(ALL_MARKETS)).split(',') if m.strip() in ALL_MARKETS]
AUDIBLE_API_HOSTS = {f"www.audible.{m}": f"api.audible.{m}" for m in ALL_MARKETS}
MARKET_BY_LANG = {'German': 'de', 'French': 'fr', 'Italian': 'it', 'Spanish': 'es', 'English': 'com'}
# Preferred store per book language: an ASIN from another store is swapped for the edition of this store
# if it can be matched unambiguously (title, author, runtime, narrator). Otherwise the existing ASIN stays.
PREFERRED_STORE = {'English': 'www.audible.com', 'German': 'www.audible.de'}
AUDIBLE_API_GROUPS = "rating,series,product_attrs,product_desc,category_ladders,contributors,media"
if not (recorder.RECORD_DIR or recorder.REPLAY_DIR):  # check 2026-11-16: the FULL publisher summary is only in product_extended_attrs - without it
    AUDIBLE_API_GROUPS += ",product_extended_attrs"  # every description came from the short merchandising text (recordings keep the old query)
DRY_RUN = os.getenv('DRY_RUN', 'False').lower() == 'true'
ABS_TIMEOUT = int(os.getenv('ABS_TIMEOUT', 30))  # Seconds per ABS API request
LOG_LEVEL = os.getenv('LOG_LEVEL', 'INFO').upper()
# Runtime check: ABS file duration vs. Audible runtime. Both limits must be exceeded to count as a different edition.
RUNTIME_TOLERANCE_PCT = float(os.getenv('RUNTIME_TOLERANCE_PCT', 15))  # 'same BOOK' (another recording may be 12-16 % longer):
RUNTIME_TOLERANCE_MIN = float(os.getenv('RUNTIME_TOLERANCE_MIN', 20))  # measured 2026-11-04 - 5 %/10 min loses 16 of 1920 verified ASINs, 10 %/15 min 6
EDITION_FILL_MIN = float(os.getenv('EDITION_FILL_MIN', 10))  # recording details (narrators, publisher, year, abridged) only when the runtime is this close
FILL_COVERS = os.getenv('FILL_COVERS', 'true').lower() == 'true'      # Set Audible cover when ABS has none
UPDATE_COVERS = os.getenv('UPDATE_COVERS', 'true').lower() == 'true'  # Replace an existing cover by the Audible cover when the book is VERIFIED (same recording); old cover backed up for undo
COVER_STATE_FILE = os.path.join(SCRIPT_DIR, "cover_state.json")  # item id -> ASIN whose Audible cover was set (no re-upload every run)
COVER_STATE = {}
# user 2026-12-01 ('The Road Virus Heads North': ABS could not download the Audible cover for a moment - the book stayed without a cover
# until its next refresh days later): a failed cover download of a book WITHOUT a cover is retried by quick mode (web UI) after
# 10 min / 1 h / 6 h. key -> {'n': failed tries, 'ts': UTC time of the last try}
COVER_RETRY_FILE = os.path.join(SCRIPT_DIR, "cover_retry.json")
COVER_RETRY = {}
cover_token = lambda asin: f"{asin}@orig"  # '@orig' = the original-size cover (2026-11-15); a plain ASIN = the old 1215 px one -> replaced once
FILLED_NARR_FILE = os.path.join(SCRIPT_DIR, "filled_narrators.json")  # item keys whose narrators WE copied from Audible (no self-confirmation)
FILLED_NARR = set()
GENRE_LANGUAGE = os.getenv('GENRE_LANGUAGE', 'en').lower()            # 'en' = translate audible.de genres, 'keep' = as delivered
SERIES_MERGE = os.getenv('SERIES_MERGE', 'true').lower() == 'true'    # ABS-only series merge task at the end
LIBRARY_REPORT = os.getenv('LIBRARY_REPORT', 'true').lower() == 'true'
SERIES_ONLY = os.getenv('SERIES_ONLY', 'false').lower() == 'true'     # Only run the ABS-only series/report task
# Remove ratings task (web UI): 'audible,goodreads,hardcover' or 'all' - only this task runs (no searches, no metadata)
REMOVE_RATINGS = {x.strip().capitalize() for x in os.getenv('REMOVE_RATINGS', '').replace('all', 'audible,goodreads,hardcover').split(',') if x.strip()}
AUTHOR_NORMALIZE = os.getenv('AUTHOR_NORMALIZE', 'true').lower() == 'true'  # Unify author spellings (series task)
SERIES_LOCK_AFTER_MERGE = os.getenv('SERIES_LOCK_AFTER_MERGE', 'false').lower() == 'true'  # Old behaviour: tag lock_series
NO_RATINGS_RECHECK_DAYS = int(os.getenv('NO_RATINGS_RECHECK_DAYS', 7))  # New releases without ratings yet
GR_MISSING_RECHECK_DAYS = int(os.getenv('GR_MISSING_RECHECK_DAYS', 30))  # Audible OK, Goodreads not found
GR_BLOCKED_RECHECK_DAYS = 1  # Goodreads blocked/unreachable during the run
GR_BLOCK_COOLDOWN = int(os.getenv('GR_BLOCK_COOLDOWN', 900))  # Pause before retrying after a Goodreads block
GR_MAX_COOLDOWNS = int(os.getenv('GR_MAX_COOLDOWNS', 0))  # Cool-downs per run before Goodreads is skipped (0 = stop at the first block, next batch tries again)
GOODREADS_SAMPLE = max(1, int(os.getenv('GOODREADS_SAMPLE', 1)))  # Goodreads only for every Nth book (the others are re-checked later); 1 = every book
GR_ID_TRIES = int(os.getenv('GR_ID_TRIES', 2))  # max Goodreads pages tried per book via Hardcover IDs
# Max Goodreads searches per run (cached URLs don't count). Keeps the first full pass under Goodreads'
# bot detection: the rest is deferred to the next run. 0 = unlimited.
GOODREADS_MAX_PER_RUN = int(os.getenv('GOODREADS_MAX_PER_RUN', 25))  # measured 2026-11-05: ~100-150 searches in a row, then a bot block for hours
# Goodreads background mode (user 2026-11-18: in Nov 2026 Goodreads blocked after 2-7 requests of a scan's burst): the web UI's
# scans run with GOODREADS_ENABLED=false; one long-running process (started by the web UI while no scan runs) asks ONE book
# every few minutes. Goodreads lines already in a rating block stay when a scan rewrites it.
GR_BACKGROUND = os.getenv('GR_BACKGROUND', '') == '1'                    # this process IS the background mode
GR_MODE_MINUTES = float(os.getenv('GR_MODE_MINUTES', 7) or 7)            # pause between two books (+-20 % jitter); 7 = the value the library runs with (2026-11-24)
GR_MODE_DAILY = int(os.getenv('GR_MODE_DAILY', 300) or 300)              # books per day at most
GR_MODE_PAUSE_MIN = float(os.getenv('GR_MODE_PAUSE_MIN', 15) or 15)      # pause after a block; doubles with every block in a row, max 6 h

# --- HEADERS & CONSTANTS ---
FIXED_USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.0.0 Safari/537.36"

GERMAN_LANG_CODES = ['de', 'deu', 'ger', 'german', 'deutsch']

LANGUAGE_MAP = {
    'englisch': 'English', 'english': 'English', 'en': 'English', 'eng': 'English', 'en-us': 'English', 'en-gb': 'English',
    'deutsch': 'German', 'german': 'German', 'de': 'German', 'deu': 'German', 'ger': 'German', 'de-de': 'German',
    'french': 'French', 'französisch': 'French', 'fr': 'French', 'fra': 'French', 'fre': 'French',
    'spanish': 'Spanish', 'spanisch': 'Spanish', 'es': 'Spanish', 'spa': 'Spanish',
    'italian': 'Italian', 'italienisch': 'Italian', 'it': 'Italian', 'ita': 'Italian',
    'dutch': 'Dutch', 'niederländisch': 'Dutch', 'nl': 'Dutch', 'nld': 'Dutch', 'dut': 'Dutch',
    'japanese': 'Japanese', 'japanisch': 'Japanese', 'ja': 'Japanese', 'jpn': 'Japanese',
}

BOOK_LANGUAGES[:] = [LANGUAGE_MAP.get(x.strip().lower(), x.strip()[:1].upper() + x.strip()[1:]) for x in os.getenv('BOOK_LANGUAGES', '').split(',') if x.strip()]

# audible.de category names -> audible.com names (best effort; unmapped names are kept and listed in the report)
GENRE_MAP_DE = {
    'science-fiction & fantasy': 'Science Fiction & Fantasy', 'science fiction & fantasy': 'Science Fiction & Fantasy',
    'science-fiction': 'Science Fiction', 'fantasy': 'Fantasy', 'epische fantasy': 'Epic', 'episch': 'Epic',
    'high fantasy': 'High Fantasy', 'dark fantasy': 'Dark Fantasy', 'urban fantasy': 'Urban', 'humorvolle fantasy': 'Humorous',
    'abenteuer': 'Adventure', 'action & abenteuer': 'Action & Adventure', 'action und abenteuer': 'Action & Adventure',
    'dystopien': 'Dystopian', 'dystopie': 'Dystopian', 'postapokalyptisch': 'Post-Apocalyptic', 'postapokalypse': 'Post-Apocalyptic',
    'space opera': 'Space Opera', 'militär': 'Military', 'militär-science-fiction': 'Military', 'cyberpunk': 'Cyberpunk',
    'zeitreisen': 'Time Travel', 'erstkontakt': 'First Contact', 'außerirdische': 'Alien Invasion',
    'drachen & fabelwesen': 'Dragons & Mythical Creatures', 'märchen & sagen': 'Fairy Tales', 'mythologie': 'Myths & Legends',
    'krimis & thriller': 'Mystery, Thriller & Suspense', 'krimi & thriller': 'Mystery, Thriller & Suspense',
    'thriller': 'Thriller & Suspense', 'krimis': 'Mystery', 'krimi': 'Mystery', 'psychothriller': 'Psychological',
    'horror': 'Horror', 'paranormal': 'Paranormal', 'historisch': 'Historical', 'historische romane': 'Historical Fiction',
    'literatur & belletristik': 'Literature & Fiction', 'belletristik': 'Literature & Fiction', 'romane': 'Literature & Fiction',
    'klassiker': 'Classics', 'zeitgenössisch': 'Contemporary', 'zeitgenössische literatur': 'Contemporary',
    'humor': 'Comedy & Humor', 'comedy & humor': 'Comedy & Humor', 'liebesromane': 'Romance', 'romantik': 'Romance', 'erotik': 'Erotica',
    'kinderhörbücher': "Children's Audiobooks", 'kinder': "Children's Audiobooks", 'jugendhörbücher': 'Teen & Young Adult',
    'jugendliche & junge erwachsene': 'Teen & Young Adult',
    'polizei': 'Police Procedurals', 'spionage': 'Espionage', 'politik': 'Political', 'politik & spionage': 'Spies & Politics',  # F622 (Dreifach)
    'biografien & erinnerungen': 'Biographies & Memoirs', 'biografien': 'Biographies & Memoirs', 'geschichte': 'History',
    'wissenschaft & technik': 'Science & Engineering', 'wissenschaft': 'Science', 'gesundheit & wellness': 'Health & Wellness',
    'religion & spiritualität': 'Religion & Spirituality', 'politik & sozialwissenschaften': 'Politics & Social Sciences',
    'wirtschaft & karriere': 'Business & Careers', 'ratgeber': 'Relationships, Parenting & Personal Development',
    'hörspiele': 'Radio & TV', 'kurzgeschichten': 'Short Stories', 'anthologien & kurzgeschichten': 'Anthologies & Short Stories',
    # F639 (import check 2026-12-11): leaves that leaked as German genres (Der Trafikant, Käpt'n Blaubär, Eine Billion Dollar, Das Jesus-Video)
    'psychologie': 'Psychological', 'literatur des absurden': 'Absurdist', 'großstadtleben': 'City Life', 'übernatürliches': 'Supernatural',
}
UNMAPPED_GENRES = set()

def _genre_rules():
    """GENRE_RULES (settings, one per line): 'Old => New' renames, 'Old => -' blocks a genre coming from Audible."""
    out = {}
    for line in os.getenv('GENRE_RULES', '').replace('\\n', '\n').splitlines():
        if '=>' in line:
            a, b = (x.strip() for x in line.split('=>', 1))
            if a: out[a.lower()] = b
    return out
GENRE_RULES = _genre_rules()

def apply_genre_rules(name):
    """None = blocked."""
    r = GENRE_RULES.get((name or '').strip().lower())
    if r is None: return name
    return None if r in ('', '-') else r

def map_genre(name, domain):
    """Translate audible.de genre names to English (GENRE_LANGUAGE=en); own rules (GENRE_RULES) afterwards."""
    return apply_genre_rules(_map_genre(name, domain))

def _map_genre(name, domain):
    if GENRE_LANGUAGE != 'en' or 'audible.de' not in str(domain): return name
    mapped = GENRE_MAP_DE.get(name.strip().lower())
    if mapped: return mapped
    UNMAPPED_GENRES.add(name)
    return name

HEADERS_BASE = {
    "User-Agent": FIXED_USER_AGENT,
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8",
    "Referer": "https://www.google.com/",
    "Upgrade-Insecure-Requests": "1",
    "Sec-Fetch-Dest": "document",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Site": "cross-site",
    "Sec-Fetch-User": "?1"
}

# Goodreads only, opt-in (user decision 2026-11-08): curl_cffi sends the TLS/HTTP2 signature of a real Chrome together
# with matching headers. No browser, no JavaScript: a WAF JS challenge (HTTP 202) still stops book pages as before.
# Budgets, throttle and the stop at a block stay unchanged.
GR_IMPERSONATE = os.getenv('GR_IMPERSONATE', 'false').lower() == 'true'
_GR_CURL, _GR_CURL_LOCK = None, threading.Lock()
GR_CURL_ERRORS = ()
if GR_IMPERSONATE:  # load the native curl_cffi library ONLY when the option is on (it was loaded always; runs crashed with SIGSEGV, 2026-11-08)
    try:
        from curl_cffi.requests.errors import RequestsError as _CurlRequestsError
        GR_CURL_ERRORS = (_CurlRequestsError,)
    except Exception:  # curl_cffi missing: the option falls back to plain requests (see gr_impersonated_get)
        pass

def gr_impersonated_get(url, params, accept_language):
    """GET with a Chrome browser signature (curl_cffi). Headers (User-Agent, sec-ch-ua ...) come from the impersonation
    profile so they fit the TLS signature; only the language is ours. Without curl_cffi: plain requests + a warning once."""
    global _GR_CURL
    with _GR_CURL_LOCK:  # one Goodreads request in flight; a curl session is not thread-safe
        if _GR_CURL is None:
            try:
                from curl_cffi import requests as creq
                _GR_CURL = creq.Session(impersonate='chrome')
                logging.info("        🧭 Goodreads: browser signature on (curl_cffi, Chrome profile)")
            except ImportError:
                _GR_CURL = False
                logging.warning("        ⚠️ GR_IMPERSONATE=true, but curl_cffi is not installed - plain requests are used")
        if _GR_CURL is False:
            return requests.get(url, headers=get_headers(), params=params, timeout=20)
        return _GR_CURL.get(url, params=params, headers={'Accept-Language': accept_language}, timeout=20)

HEADERS_ABS = {"Authorization": f"Bearer {API_TOKEN}", "Content-Type": "application/json"}
class TimeoutSession(requests.Session):
    """requests.Session that applies a default timeout to every request."""
    def request(self, *args, **kwargs):
        kwargs.setdefault('timeout', ABS_TIMEOUT)
        return super().request(*args, **kwargs)

abs_session = TimeoutSession()
abs_session.headers.update(HEADERS_ABS)

# Regex
RE_ASIN = re.compile(r'ASIN[:\s]*(B0\w+)')
RE_ISBN_JSON = re.compile(r'"isbn"\s*:\s*"([0-9]{10,13})"')
RE_ASIN_JSON = re.compile(r'"asin"\s*:\s*"([A-Z0-9]{10})"')
RE_URL_ASIN = re.compile(r'(?:creativeASIN|asin)=([A-Z0-9]{10})')
# Old blocks are searched only inside our rating block. ABS stores '<br />' and '&amp;'.
RE_BLOCK_HEAD = re.compile(r'^(Audible|Goodreads|Hardcover) \(')  # first line of one source inside the rating block
# Block frame: '─── Ratings & Infos ───' ... '───────────' (user 2026-11-09: the old '⭐' frame looked like a rating with the yellow-star set).
# The old frame is still recognised; its end is a LINE of its own ('<br>⭐'), so a yellow-star rating line never ends the block early.
BLOCK_RULE = '─' * 3
BLOCK_END = '─' * 15
RE_RATING_BLOCK = re.compile(r'(?s)(?:<br\s*/?>\s*)*(?:⭐|─{3,})\s*(?:Ratings|Bewertungen)\b.*?<br\s*/?>\s*(?:⭐|─{3,})(?=\s*(?:<|$))(?:\s|<br\s*/?>)*')  # top or bottom, EN or DE head
# F637 (user 2026-12-09): the line icons (🏆 🎙️ 📖) of a source may be a link to its book page - '<a href="URL" target="_blank">🏆</a>'
# (ABS's sanitizer keeps href / target of an 'a'). Every reader of the block accepts the plain and the linked icon.
RATING_ICON_PAT = r'(?:<a\b[^>]*>\s*)?(?:🏆|🎙️|🎙|📖)(?:\s*</a>)?'
RE_ICON_LEAD = re.compile(r'^(<a\b[^>]*>\s*)?(🏆|🎙️|🎙|📖)(\s*</a>)?(?= )')  # the icon at the start of one rating line
RE_A_OPEN = re.compile(r'<a\b(?:[^>]*?\bhref\s*=\s*(["\'])(.*?)\1)?[^>]*>', re.I)  # an opening 'a' tag and its href
RE_SAFE_HREF = re.compile(r'https://[^\s"\'<>&]+')
RE_CLEAN_TITLE = re.compile(r'(?i)\b(unabridged|abridged|audiobook|graphic audio|dramatized adaptation)\b|[\(\[].*?[\)\]]')
RE_VOL = re.compile(r'(?i)(?:\b(?:book|vol\.?|volume|part|no\.?|band|teil|folge|tome|libro|tomo)|#)\s*(\d+(?:\.\d+)?)')  # F314: Band/Teil/Tome  # F298: 'Vol. 4.5' is ONE volume (was {4, 5})
RE_TEXT_RATING = re.compile(r'([0-9]+[.,]?[0-9]*)\s*(?:out of|von)\s*5\s*(?:stars|Sternen)', re.IGNORECASE)
RE_TEXT_COUNT = re.compile(r'\((?:[0-9]{1,3}(?:[.,][0-9]{3})*|[0-9]+)\s*(?:ratings|Bewertungen|votes)?\)', re.IGNORECASE)

# --- NORMALIZATION CONSTANTS ---
NUMBER_MAP = {
    'one': '1', 'two': '2', 'three': '3', 'four': '4', 'five': '5', 'six': '6', 'seven': '7', 'eight': '8', 'nine': '9', 'ten': '10',
    'eins': '1', 'zwei': '2', 'drei': '3', 'vier': '4', 'fünf': '5', 'sechs': '6', 'sieben': '7', 'acht': '8', 'neun': '9', 'zehn': '10'
}
RE_NOISE = re.compile(r'(?i)\b(?:book|vol\.?|volume|part|no\.?|nr\.?|band|teil|buch|reihe|serie|series|episode|chapter|kapitel)\b')

RE_RAW_STORY = re.compile(r'story-value="([0-9.]+)"')
RE_RAW_PERFORMANCE = re.compile(r'performance-value="([0-9.]+)"')
RE_RAW_OVERALL = re.compile(r'value="([0-9.]+)"') 
RE_RAW_COUNT = re.compile(r'count="(\d+)"')

stats = _Stats({k: 0 for k in ["processed", "success", "failed", "no_data", "skipped", "partial", "cooldown", "recycled", "asin_found", "isbn_added", "isbn_repaired", "asin_migrated", "meta_updated", "manual_retrigger", "no_ratings_yet", "gr_missing", "recheck", "gr_deferred", "cover_added", "chapters", "desc_filled", "series_merged", "other_edition", "hc_found", "hc_missing", "rating_only", "failed_transient"]})
stats['aborted_ratelimit'] = False
SUMMARY_INDEX_FILE = os.path.join(SCRIPT_DIR, 'summary_index.json')  # asin -> [title, start of Audible's summary] (description of another book)
SUMMARY_INDEX = {}
IDENTITY_DESC_FILE = os.path.join(SCRIPT_DIR, 'identity_desc.json')  # books whose description was replaced after a confirmed other-book ASIN
IDENTITY_DESC = set()
SHARED_DESC_FILE = os.path.join(SCRIPT_DIR, 'shared_descriptions.json')  # keys whose text another library book has too (series task)
SHARED_DESC = set()
IDENTITY_META_FILE = os.path.join(SCRIPT_DIR, 'identity_meta.json')  # books whose title/authors/series came once from a confirmed other-book ASIN
IDENTITY_META = set()
SERIES_LIST_DAYS = float(os.getenv('SERIES_LIST_DAYS', 1))  # missing volumes: Audible series lists cached this long (user 2026-11-15: was 7 days, new volumes came a week late)
FIXED_USER_AGENT_WEB = 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36'  # twin web search only
TWIN_WEB_FILE = os.path.join(SCRIPT_DIR, 'twin_web_misses.json')  # hit ASIN -> time: the preferred store's web search found no twin (not asked again for 180 days)
REDOWNLOAD_FILE = os.path.join(SCRIPT_DIR, 'redownload.json')  # books whose FILE is the problem (user 2026-11-26): read by the audiobook chain
NEW_PENDING_FILE = os.path.join(SCRIPT_DIR, 'new_pending.json')  # new books not matched yet (they keep the new-book rules)
NEW_PENDING = set()
# F519 (review round 59): a book queued as a manual update / revert that the book step did NOT process in this run (Audible canary
# failed, net_guard / rate-limit abort, batch full) but that the library task wrote lost its manual status: history stamp + fingerprint
# refresh + the journal time hid the user's edit until REFRESH_DAYS. Such books are kept here and queued as manual updates next run.
PENDING_MANUAL_FILE = os.path.join(SCRIPT_DIR, 'pending_manual.json')
PENDING_MANUAL = set()  # F519: loaded at the start (keys still owed a manual-update check)
MANUAL_QUEUED = set()   # F519: keys build_queue queued as manual update / revert in this run
BOOK_DONE = set()       # F519: keys whose book step ran to its end in this run (no rate-limit abort, no network outage)

def manual_unprocessed():
    """F519: manual updates / reverts (queued now or pending from earlier) the book step has not processed in this run."""
    with IO_LOCK: return (MANUAL_QUEUED | PENDING_MANUAL) - BOOK_DONE

def save_pending_manual():
    """F519: persisted for the next run (never in DRY_RUN); a processed book leaves the file."""
    if not DRY_RUN: rw_json(PENDING_MANUAL_FILE, sorted(manual_unprocessed()))
NEW_BOOK_DAYS = int(os.getenv('NEW_BOOK_DAYS', 30))  # 'new book' = never processed and added to ABS within these days
# library audit 2026-11-28: the rules added then (series label at the end of the title, cover of the accepted ASIN, role suffixes on narrators
# and editors) change only recently added books - true = the whole library (the user's decision)
NEW_RULES_LIBRARY = os.getenv('NEW_RULES_LIBRARY', 'true').lower() == 'true'  # user 2026-11-28: on for the whole library
# F639 (import check 2026-12-11): a book-club / pick note says where the book was recommended, not what it is - "Reese's Book Club (A Novel)"
# (Eleanor Oliphant Is Completely Fine), 'A Read with Jenna Pick (A Novel)' (The Lincoln Highway), "Oprah's Book Club", 'GMA Book Club Pick'
CLUB_NOTE639 = (r"(?:an?\s+)?(?:[a-z]+['’]s\s+book\s+club(?:\s+(?:pick|selection))?"
                r"|(?:good\s+morning\s+america|gma|today(?:\s+show)?|read\s+with\s+jenna)(?:\s+book\s+club)?\s+(?:pick|selection)"
                r"|book\s+club\s+(?:pick|selection))")
RE_GENERIC_SUBTITLE = re.compile(r'(?i)(?:an?\s+)?(?:novel|novella|thriller|novel of suspense|mystery novel|fantasy novel|science fiction novel)\.?'
                                 r'|(?:ein\s+)?(?:roman|thriller|fantasy-?roman|kriminalroman)\.?'  # F477: German 'Roman' (Das Herz der Zwerge 2) = 'A Novel'
                                 rf'|{CLUB_NOTE639}(?:\s*[(\[]\s*(?:an?\s+)?novel\s*[)\]]|[,:]?\s+(?:an?\s+)?novel)?\.?'
                                 rf'|(?:an?\s+)?novel\s*[(\[]\s*{CLUB_NOTE639}\s*[)\]]')
# F639 (import check 2026-12-11): marketing in parentheses at the end of Audible's title - 'The Nickel Boys (Winner 2020 Pulitzer Prize for
# Fiction)', "(Oprah's Book Club)", '(... Prize Winner)', '(A Read with Jenna Pick)'; a real bracket ('(Rewrite)') never matches
RE_TITLE_PROMO639 = re.compile(r"(?i)\s*[(\[]\s*(?:winner\b[^()\[\]]*\b(?:prize|award|medal)\b[^()\[\]]*|[^()\[\]]*\b(?:prize|award|medal)[\s-]+winn(?:er|ing)\b[^()\[\]]*"
                               r"|[^()\[\]]*\bbook\s+club\b[^()\[\]]*|[^()\[\]]*\bpick)\s*[)\]]\s*$")
# F639: Audible's 'Signature Performance' editions carry it in the title - 'A Christmas Carol: A Signature Performance by Tim Curry'
RE_SIGNATURE639 = re.compile(r'(?i)\s*[:\-–]\s*an?\s+signature\s+performance\s+by\s+[^:()\[\]]+$')


def title_edition_cut639(t):
    """F639: a title without Audible's trailing marketing parenthesis / 'Signature Performance' note (None-safe; at least 2 characters stay)."""
    t0 = str(t or '')
    x = RE_SIGNATURE639.sub('', RE_TITLE_PROMO639.sub('', t0)).strip()
    return x if len(x) >= 2 else t0


def bracket_junk639(cur, aud):
    """F639 (import check 2026-12-11, '[Cormoran Strike 08] - The Hallmarked Man' = Audible 'The Hallmarked Man' after normalize_title_text,
    which drops every [..] / (..)): the current title carries bracketed text (or a leading '[...] - ' label) Audible's title of the same
    recording does not have - Audible's title is the clean one. A bracket in other bracket characters ('Enemy A[n]t' / 'A(n)t', F612) or
    one Audible has too is no junk."""
    if not cur or not aud or normalize_title_text(cur) != normalize_title_text(aud): return False
    inner = lambda t: {re.sub(r'\W+', ' ', x.lower()).strip() for x in re.findall(r'[(\[]([^()\[\]]*)[)\]]', t or '')}
    return bool(inner(cur) - inner(aud))


# F639 (import check 2026-12-11, user): a franchise owner's name in front of a title written by another author ('Tom Clancy Chain of Command',
# 'Tom Clancy: Power and Empire' by Marc Cameron; siblings 'Locked On', 'Command Authority') - no part of the title. Known names + the
# other authors of the book's series in the library
BRAND_AUTHORS639 = ('Tom Clancy', 'Robert Ludlum', 'Clive Cussler', 'Vince Flynn')


def brand_prefix_cut639(t, book_authors, series_author_keys=()):
    """F639: Audible's title without a leading '<Name> ' / '<Name>: ' / "<Name>'s " when <Name> is a franchise name (BRAND_AUTHORS639) or an
    author of the book's series (series_author_keys = name_key's), and NOT one of the book's own authors. The rest must be a title of its
    own (capitalised, >= 2 characters). None = no such prefix."""
    from abs_series import name_key as _nk
    own = {_nk(a) for a in book_authors or [] if a}
    names = {_nk(b) for b in BRAND_AUTHORS639} | set(series_author_keys or ())
    for n_ in (1, 2):  # a two- or three-word name ('Tom Clancy', 'J. R. Ward')
        m = re.match(r"^((?:[A-Z][\w.-]*\s+){%d}[A-Z][\w-]*)(?:['’]s\s+|\s*:\s+|\s+)(?=[A-Z0-9\"'“‘])(.{2,})$" % n_, str(t or '').strip())
        if m and (k := _nk(m.group(1))) and k not in own and k in names: return m.group(2).strip()
    return None


def folder_range639(item_data):
    """F639 (import check 2026-12-11, '01-05 - The Once and Future King {Neville Jason}'): the book folder's range prefix 'NN-MM - ' as
    'N-M' (lead zeros off), else None. A number chain without ' - ' after it ('11-22-63') is none."""
    base = str((item_data or {}).get('relPath') or '').replace('\\', '/').rstrip('/').split('/')[-1]
    m = re.match(r'^(\d{1,3})\s*[-–]\s*(\d{1,3})\s+-\s+\S', base)
    return f"{int(m.group(1))}-{int(m.group(2))}" if m and int(m.group(1)) < int(m.group(2)) else None
NEW_VOLUMES = []  # missing volumes that became available since the last report (run summary / notification)
SOURCE_DOWN = {}  # source -> reason: failed canary check or tripped breaker (source_health.py); nothing is counted or written from it
BREAKER = None
SOURCE_CANARY = os.getenv('SOURCE_CANARY', 'true').lower() == 'true'  # tests replaying recordings switch it off (no live canary request)
GR_STATE = {'blocked': False, 'cooldowns': 0, 'searches': 0, 'pages': 0, 'pages_blocked': False}
GR_CACHE = {}  # Filled in main()  # Set once Goodreads blocks us; GR is then skipped for the rest of the run
reports = {"audible": {}, "goodreads": {}, "isbn": {}}
AUTHOR_NOTES = []  # Author spelling differences between ABS and Audible (report only)
SERIES_ALIASES, SERIES_INDEX = {}, {}  # Loaded in main()
AUD_GENRES = set()  # genres mapped from Audible categories (all runs, AUD_GENRES_FILE)
GENRE_DROPS_FILE = os.path.join(SCRIPT_DIR, 'genre_drops.json')  # key -> genre keys Audible shows as off-genre for this book (2026-11-16)
GENRE_DROPS = {}  # the series fill never adds them (else 'Cyberpunk' dropped by the book step came back from the other volumes)
USER_DROPS_FILE = os.path.join(SCRIPT_DIR, 'user_drops.json')  # F128 (user 2026-12-01): {key: {'genres': [genre keys], 'tags': [tags]}} you removed on the review list
USER_DROPS = {}  # never added again (Audible's categories, Hardcover's votes, the series fill)

def user_dropped(key, kind):
    e = USER_DROPS.get(key) if isinstance(USER_DROPS.get(key), dict) else {}
    return {str(x).lower() for x in (e.get(kind) or [])}

def without_user_dropped_series(key, new_series, cur_series):
    """F636: the planned series list without the series you removed from this book (user_drops 'series'); a series the book
    still holds stays (never removed by this). Returns the list (the same object when nothing is dropped)."""
    dr = user_dropped(key, 'series')
    if not dr: return new_series
    have = {str(x.get('name') or '').lower() for x in cur_series or []}
    out = [x for x in new_series or [] if str(x.get('name') or '').lower() not in dr or str(x.get('name') or '').lower() in have]
    return new_series if len(out) == len(new_series or []) else out

GENRE_SERIES_DROPS_FILE = os.path.join(SCRIPT_DIR, 'genre_series_drops.json')  # key -> big genre + sub-genres the series check removed
GENRE_SERIES_DROPS = {}
GENRE_LADDERS = {}
# 2026-11-17 genre ping-pong: the series step checks ALL books but knew Audible's ladders only for the books of THIS run - a scheduled
# 25-book run took 'Classics' / Fantasy / Science Fiction away again that the last full run had set (16 books flipped every run).
# The ladders are kept between runs; a book's entry is replaced whenever it is processed.
GENRE_LADDERS_FILE = os.path.join(SCRIPT_DIR, 'genre_ladders.json')
GENRE_HC = {}  # key -> Hardcover readers' votes {'Fantasy': n, 'Science Fiction': m} (arbiter between the two, genre loop 2026-11-16)  # key -> Audible's category ladders of this run: the series task applies the same rules after its fill (one run)
SEQ_TITLES = {}  # (lib, series name lower, number) -> normalized titles holding it (filled by build_queue)

def _first_author(names):
    from abs_series import name_key
    return name_key(str(names or '').split(',')[0])  # F97: a name in another script is no '' shared by all such authors

def title_shared(key, title, cand_rt=None):
    """Another library book has the same title (an ABS rescan gave five Solo Leveling books 'Vol. 7', fourteen Mushoku Tensei books
    the bare series name): the title cannot tell the volumes apart, only the runtime can."""
    own = TITLE_OWNERS.get((key.split('_')[0], normalize_title_text(title or '')), set()) if key else set()
    mine = {a for k, a in own if k == key}
    # same title AND same author ('Threshold' by two authors is no doubt); with cand_rt: only an owner whose runtime would ALSO fit the
    # candidate makes it ambiguous (Judicator Jane 1 vs 6: the other book is far longer -> the candidate can only be this one)
    return any(k != key and (a in mine or not mine) and (cand_rt is None or not KEY_DUR.get(k) or not runtime_mismatch(KEY_DUR[k], cand_rt)) for k, a in own)

def folder_volume_conflict(item_data, key, title, meta):
    """ABS metadata of ANOTHER volume (an ABS rescan with an old metadata.json gave Solo Leveling 2, 3, 5 and 8 the title, ASIN and number
    of volume 7): the title is shared by several library books AND the book folder ('2 - Solo Leveling, Vol. 2 - Ki Hong Lee') names
    another title with a number that neither the ABS title nor the ABS series number has. Returns {'title', 'num'} of the folder or None."""
    if not title_shared(key, title): return None
    parts = [p_ for p_ in str((item_data or {}).get('relPath') or '').replace('\\', '/').split('/') if p_.strip()]
    if len(parts) < 3: return None  # author/series/book: only books inside a series folder
    m = re.match(r'^(?:book\s*)?(\d+(?:\.\d+)?)\s+-\s+(.+)$', parts[-1].strip(), re.I)
    if not m: return None
    f_title = re.sub(r'\s*\{[^}]*\}', '', m.group(2).split(' - ')[0]).strip()
    try: f_num = float(m.group(1))
    except ValueError: return None
    if not f_title or normalize_title_text(f_title) == normalize_title_text(title): return None
    nums = set()
    for x in meta.get('series') or []:
        try: nums.add(float(str(x.get('sequence')).strip()))
        except (TypeError, ValueError): pass
    for v in extract_volume(title or ''):
        try: nums.add(float(v))
        except ValueError: pass
    if not nums or f_num in nums: return None
    return {'title': f_title, 'num': strip_lead0(m.group(1))}

def tag_volume_conflict(item_data, title, meta):
    """The embedded tags of the audio file (title / album, set by the publisher or the download tool) name ANOTHER volume than the
    ABS title: 'Publisher's Pack 3: Books 5-6' (grouping '#5') in a file whose ABS title and folder say 'Publisher's Pack 1' (2026-11-09).
    Returns {'title', 'num'} like folder_volume_conflict (the search then needs the runtime to ±2 min) or None."""
    files = ((item_data or {}).get('media') or {}).get('audioFiles') or []
    tags_ = (files[0].get('metaTags') or {}) if files else {}
    t_title = (tags_.get('tagTitle') or tags_.get('tagAlbum') or '').strip()
    if not t_title or normalize_title_text(t_title) == normalize_title_text(title): return None
    head = lambda t: normalize_title_text(re.split(r'\s*[:(]\s*', t)[0])
    if head(t_title) != head(title): return None  # another book altogether - only another VOLUME of the same title counts
    t_vols, a_vols = extract_volume(t_title.split(':')[0] + ':' + t_title.split(':')[1] if t_title.count(':') else t_title), extract_volume(title)
    if not t_vols or not a_vols or t_vols & a_vols: return None
    gm = re.search(r'#\s*(\d+(?:\.\d+)?)', tags_.get('tagGrouping') or '')
    nums = {str(x.get('sequence')).strip() for x in meta.get('series') or [] if x.get('sequence')}
    if gm and gm.group(1) in nums: return None  # the grouping agrees with ABS: no proof
    return {'title': re.sub(r'(:\s*[^:]+)\1$', r'\1', t_title), 'num': gm.group(1) if gm else None}

def seq_shared(lib, name, seq):
    """Two or more DIFFERENT books of the library hold this number in this series (an ABS rescan put three Witcher books at #0.5)."""
    q = str(seq or '').strip()
    return bool(q) and len(SEQ_TITLES.get((lib, str(name or '').strip().lower(), q), ())) > 1

def search_series(lib, series):
    """ABS series for the ASIN search: a number that two or more DIFFERENT books of the same series share (e.g. three Witcher
    books at #0.5 after an ABS rescan) is no evidence and must not reject the right product -> number unknown."""
    out = []
    for x in series or []:
        q = str(x.get('sequence') or '').strip()
        if seq_shared(lib, x.get('name'), q):
            logging.info(f"        ℹ️ Series '{x.get('name')}' #{q} is shared by several books in ABS: number not used as evidence")
            x = dict(x, sequence=None)
        out.append(x)
    return out

SOLO_AUTHORS = {}  # author_key -> number of library books that list ONLY this author (co-author evidence, author loop 2026-11-15)
SERIES_AUTHOR_N = {}  # F312: (lib, series name lower, author key) -> number of books of the series that credit the author
SERIES_AUTHORS = {}  # (lib, series name lower) -> keys of ALL authors of its books (a co-author already credited in the series, 2026-11-28)
SERIES_FACTS = {}  # (lib, series name lower) -> {'n': books, 'authors': first authors, 'folders': series folders, 'name'} (from the listing)
FOLDER_SERIES = {}  # (lib, parent folders of the book lower) -> [{series names lower} of every book in that folder] (from the listing)


def folder_name_only(lib, item_data, folder_series, aud_names):
    """user 2026-11-22: 'Camp Half-Blood Chronicles' (the folder) was kept next to Audible's 'Percy Jackson and the Olympians' on the new
    volumes 3 and 4, while volumes 1, 2 and 5 in the same folder only carry Percy Jackson. A folder series is a real (sub-)series only
    when the other volumes in that folder carry it too ('Disciples of the Horned One' in 'Soul Force Saga': all three have both).
    True when another book in the same folder has one of Audible's series but not the folder series."""
    parts = [p.strip().lower() for p in str((item_data or {}).get('relPath') or '').replace('\\', '/').split('/') if p.strip()][:-1]
    fs, auds = str(folder_series or '').strip().lower(), {str(n).strip().lower() for n in aud_names if n}
    others = FOLDER_SERIES.get((lib, '/'.join(parts))) or []
    return any(s & auds and fs not in s for s in others)

def folder_series_of(n, a, x, folder, same, book_variant=frozenset()):
    """F452: the book's only series n is its FOLDER series and Audible's series a is the same series under a longer name: a's words start
    with n's or hold them ('Expert System' / "Expert System's Brother"), the numbers do not differ, no edition variant (full cast ...)."""
    from abs_series import series_variant as _v
    if not (folder and n and same(n, folder)) or not (a or {}).get('name') or (_v(a['name']) - set(book_variant or ())): return False
    pl = lambda s: re.sub(r'^the\s+', '', re.sub(r'[\W_]+', ' ', fold_accents(s or '').lower()).strip())
    pn, pa = pl(n), pl(a['name'])
    if not pn or pn == pa or f' {pn} ' not in f' {pa} ': return False
    q1, q2 = strip_lead0(str(x.get('sequence') or '').strip()), strip_lead0(str(a.get('sequence') or '').strip())
    return not (q1 and q2 and q1 != q2)

PSEUDO_SERIES_RE = re.compile(r'(?i)\s*(?:the\s+)?(?:stand[\s-]?alones?|stand[\s-]?alone\s+(?:novels?|books?|stories)|einzelb[äa]nde?|einzelromane?)\s*')

def series_cleanup(lib, item_data, series, aud_series, book_authors, book_variant, verified, book_lang=None):
    """Series that do not belong to the book (user findings 2026-11-08), decided with Audible's list for the SAME book.
    series: current [{'name','sequence'}]; aud_series: Audible's [{'name','sequence'}] (already same edition). Returns (new list, notes)."""
    from abs_series import series_key as _k, series_variant as _v, author_key
    if not verified: return series, []
    same = lambda a, b: a.strip().lower() == b.strip().lower() or (_k(a) == _k(b) and _v(a) == _v(b))
    fact = lambda n: SERIES_FACTS.get((lib, n.strip().lower())) or {'n': 1, 'authors': set(), 'folders': set()}
    listed = lambda n: any(same(n, a['name']) for a in aud_series)
    parts = [p.strip().lower() for p in str(item_data.get('relPath') or '').replace('\\', '/').split('/') if p.strip()]
    folder = parts[1] if len(parts) >= 3 else None
    me = {_first_author(', '.join(book_authors))}
    out, notes = [dict(x) for x in series], []
    german_book = map_language(book_lang) == 'German'
    from abs_series import foreign_for_book as _ffb
    fm = re.match(r'^(?:book\s*)?(\d+(?:\.\d+)?)\s+-\s+', parts[-1]) if parts else None
    # round 2 (2026-11-09): the book sits in a folder named like Audible's series of the same recording ("R.A. Salvatore's War Of The
    # Spider Queen (Complete Series)/02 - Insurrection") -> that series is added even when the book has another one; an unnumbered
    # series Audible does not list whose books ALL sit in that folder is a stale name for it ('Forgotten Realms: Anthologies') and goes
    plain_ = lambda x: re.sub(r'[\W_]+', ' ', (x or '').lower()).strip()
    f_key = plain_(re.sub(r'\s*\((?:the\s+)?(?:complete\s+)?(?:series|saga|collection|reihe)\)\s*$', '', folder or '', flags=re.I)) if folder else ''
    for a in aud_series:
        # the folder names exactly this series (no normalisation: 'The Witcher' is not 'The Witcher (Full-Cast Editions)')
        # F375: 'The Book of the Long Sun' (folder) = Audible's 'Book of the Long Sun Series' - a leading 'The' / trailing 'Series' is no difference
        pk_ = lambda x: re.sub(r'\s+series$', '', re.sub(r'^the\s+', '', plain_(x)))
        canon_f = canonical_series(lib, a['name'], book_authors, book_variant)[0] if f_key and pk_(a['name']) == pk_(f_key) else None
        # code loop 2026-11-30 (F88): the book may hold the series under its CANONICAL name already ('Drenai' for Audible's 'Drenai
        # [publication order]' via the alias list) - it was added a second time ('Drenai' #2, 'Drenai' #2)
        if canon_f and not (_v(a['name']) - book_variant) and not any(same(y['name'], a['name']) or same(y['name'], canon_f) for y in out):
            add = {'name': canon_f, 'sequence': a.get('sequence')}
            out.append(add); notes.append(f"'{add['name']}'{' #' + str(add['sequence']) if add.get('sequence') else ''} added (Audible's series = the book's folder)")
            for y in list(out):
                fy = fact(y['name'])
                if y is not add and not y.get('sequence') and not listed(y['name']) and fy.get('folders') == {folder} and not same(y['name'], folder):
                    out.remove(y); notes.append(f"'{y['name']}' removed (unnumbered, Audible does not list it, all its books are in the folder of '{add['name']}')")
    recent_sc = (time.time() * 1000 - float(item_data.get('addedAt') or 0)) <= NEW_BOOK_DAYS * 86400000
    for x in list(out):
        if (NEW_RULES_LIBRARY or recent_sc) and PSEUDO_SERIES_RE.fullmatch(x['name'] or '') and not listed(x['name']):
            # loop 2026-11-29 (5 Tchaikovsky novels in 'Standalone Novels'): 'standalone' is no series - Audible lists none for them
            out.remove(x); notes.append(f"'{x['name']}' removed (no series: it only says the book stands alone)")
    for x in list(out):
        n = x['name']
        if x.get('sequence') and map_language(book_lang) == 'English' and clash_seq(lib, n, x['sequence'], book_lang) \
                and not any(same(n, a['name']) and _seq_num(a.get('sequence')) == _seq_num(x['sequence']) for a in aud_series) \
                and not (fm and folder and same(n, folder) and strip_lead0(fm.group(1)) == strip_lead0(str(x['sequence']))):
            # audit 2026-11-28 ('His Dark Materials Part 1: Northern Lights' {Full Cast} and 'The Golden Compass (Book 1)' {Ruth Wilson}:
            # two recordings of ONE work under its two titles; the folder 'His Dark Materials/01 - ...' confirms #1): the book's folder of
            # this series with the same number keeps it
            # another work has this number in this series and Audible does not confirm it for this book (English books only: a German
            # translation in two parts legitimately shares a number). Audible's number of this series, else the folder number, else none;
            # Audible's sub-series that carries the same number is added ('A Little Hatred' = The Age of Madness #1).
            old_q = x['sequence']
            own = next((a for a in aud_series if same(n, a['name']) and a.get('sequence')), None)
            if own: x['sequence'] = own['sequence']
            elif fm and folder and same(n, folder) and (strip_lead0(fm.group(1))) != str(old_q): x['sequence'] = strip_lead0(fm.group(1))
            else: x['sequence'] = None
            notes.append(f"'{n}' #{old_q} is held by another book too and Audible does not confirm it -> #{x['sequence'] or '-'}")
            for a in aud_series:
                if re.fullmatch(r'\d+(?:\.\d+)?', str(a.get('sequence') or '').strip()) and _seq_num(a.get('sequence')) == _seq_num(old_q) \
                        and not same(n, a['name']) and not any(same(y['name'], a['name']) for y in out):
                    add = {'name': canonical_series(lib, a['name'], book_authors, book_variant)[0], 'sequence': a.get('sequence')}
                    out.append(add); notes.append(f"'{add['name']}' #{add['sequence']} added (the sub-series the number came from)")
        if not aud_series and folder and (non_latin_name(n) or _ffb(n, book_lang)):
            # Audible lists no series: the library series the other books of this FOLDER are in ('Les Annales de la Compagnie Noire' on
            # 'Glen Cook/The Black Company/1 - The Black Company' -> 'The Chronicles of the Black Company'), number from the folder
            libs = [v for k_, v in SERIES_FACTS.items() if k_[0] == lib and folder in v['folders'] and v['n'] >= 2 and v['name'] != n
                    and (v['authors'] & me) and not non_latin_name(v['name']) and not _ffb(v['name'], book_lang)]
            if len(libs) == 1:
                x['name'] = libs[0]['name']
                if fm: x['sequence'] = strip_lead0(fm.group(1))
                notes.append(f"'{n}' -> '{x['name']}' (not English/German; the series of the other books in this folder)")
                continue
        if german_book and re.search(r'(?i)\b(der|die|das|des|und|von|vom|im)\b', n): continue  # a German book keeps its German series name
        if listed(n):
            a = next(a['name'] for a in aud_series if same(n, a['name']))
            lib_a = SERIES_FACTS.get((lib, a.strip().lower()))
            if a != n and lib_a and fact(n)['n'] <= 2 and lib_a['n'] > fact(n)['n']:  # 'Remembrance of Earth's Past' -> the library's 'The Remembrance ...'
                x['name'] = lib_a['name']; notes.append(f"'{n}' -> '{lib_a['name']}' (Audible's series, spelled as in the library)")
            continue
        others = [y for y in out if y is not x]
        others_ok = any(listed(y['name']) or (folder and same(y['name'], folder)) for y in others)
        from abs_series import foreign_for_book as _ffb
        variant_dup = any(y is not x and _k(y['name']) == _k(n) and _v(n) - book_variant for y in out)  # 'X (Omnibus)'/'X Manga' next to 'X'
        if aud_series and others_ok and (variant_dup or non_latin_name(n) or _ffb(n, book_lang)):  # NOT by book count: 'Skyward Flight' is real
            missing = [a for a in aud_series if not any(same(y['name'], a['name']) for y in out)]
            near = [a for a in missing if non_latin_name(n) or _ffb(n, book_lang) or difflib.SequenceMatcher(None, _k(n), _k(a['name'])).ratio() >= 0.75]
            if missing and not near: continue  # an own sub-series ('Hoid's Travails') next to a missing Audible series: leave it
            missing = near
            if missing:  # 'Realms of the Elderlings' #14 while Audible's 'Realm of the Elderlings' is not on the book: take Audible's
                a = missing[0]; canon = canonical_series(lib, a['name'], book_authors, book_variant)[0]
                x['name'], x['sequence'] = canon, a.get('sequence') or x.get('sequence')
                notes.append(f"'{n}' -> '{canon}' (Audible does not list '{n}', but lists '{a['name']}' which the book lacks)")
            else:
                out.remove(x); notes.append(f"'{n}' removed (Audible does not list it; the book is in {', '.join(repr(y['name']) for y in others)})")
        elif not aud_series and others_ok and fact(n)['n'] == 1 and not (folder and same(n, folder)):
            out.remove(x); notes.append(f"'{n}' removed (single-book series; the book is in its folder series)")
        elif (NEW_RULES_LIBRARY or recent_sc) and not aud_series and not others and fact(n)['n'] == 1 and not (folder and same(n, folder)) \
                and normalize_title_text(((item_data.get('media') or {}).get('metadata') or {}).get('title') or '') in (
                    {normalize_title_text(n)} | {normalize_title_text(p_) for p_ in re.split(r'\s+[/&]\s+', n)[:1] if re.search(r'\s[/&]\s', n)}):
            # F315 (parallel review round 6): also a BUNDLE named like the book ('Cujo / Rattlesnakes' #1 on Cujo, Hardcover's series)
            # loop 2026-11-29 ('Tigana' #1, 'Fight Club' #1, 'Service Model' #1: standalones in a series named like the book, the only book
            # of it, Audible lists no series): no series
            out.remove(x); notes.append(f"'{n}' removed (named like the book, its only book, Audible lists no series)")
        elif (NEW_RULES_LIBRARY or recent_sc) and not listed(n) and not (folder and same(n, folder)) and not x.get('sequence') \
                and any(author_key(n) == author_key(a_) for a_ in book_authors or []):
            # loop 2026-11-30 (F78): a series named exactly like the book's author ('Stephen King' on 11-22-63, 'Steven R. Boyett' on Fata
            # Morgana: the file's grouping tag) - no series; you removed 'Alastair Reynolds' from Eversion the same way (2026-11-25)
            out.remove(x); notes.append(f"'{n}' removed (it is the author's name, Audible does not list it)")
        elif german_book and aud_series and others_ok and not listed(n) and not (folder and same(n, folder)):
            # 'Lightbringer' (original English numbering) next to Audible's 'Licht-Saga' on the German edition: one series, the German one
            out.remove(x); notes.append(f"'{n}' removed (German book: Audible lists {', '.join(repr(a['name']) for a in aud_series)}, the book is in it)")
        elif fact(n)['n'] == 1 and not (fact(n)['authors'] - me - {''}) and any(
                k_[0] == lib and v['name'] != n and _k(v['name']) == _k(n) and v['authors'] and not (v['authors'] & me) for k_, v in SERIES_FACTS.items()):
            out.remove(x); notes.append(f"'{n}' removed (named like another author's series, Audible does not list it)")
        elif aud_series and not others and fact(n)['n'] <= 2 and not listed(n):
            a = aud_series[0]; canon = canonical_series(lib, a['name'], book_authors, book_variant)[0]
            if non_latin_name(n) or _ffb(n, book_lang):
                x['name'], x['sequence'] = canon, a.get('sequence') or x.get('sequence')
                notes.append(f"'{n}' -> '{canon}' (only series of the book, not English/German, Audible does not list it)")
            elif folder_series_of(n, a, x, folder, same, book_variant):
                # F452 (shadow test 2026-12-03 P5): 'Expert System' (the folder, the number from the folder) next to Audible's "Expert System's
                # Brother" #1 was a second copy of one series - Audible's longer name of the folder series replaces it
                x['name'], x['sequence'] = canon, a.get('sequence') or x.get('sequence')
                notes.append(f"'{n}' -> '{canon}' (the folder's short name of Audible's series)")
            elif not any(same(y['name'], canon) for y in out) and not (__import__("abs_series").covered_by_series(canon, a.get('sequence'), out) and not ((SERIES_FACTS.get((lib, canon.strip().lower())) or {}).get('n', 0) and re.fullmatch(r'\d+(?:\.\d+)?', str(a.get('sequence') or '').strip()))):  # ADD: 'Chains of the Fallen' is a real sub-series of Audible's 'Soul Force Saga'; F497 (round 48): not when the book step's rule says the book's series already name it (Warbreaker / The Cosmere)
                out.append({'name': canon, 'sequence': a.get('sequence')})
                notes.append(f"'{canon}' #{a.get('sequence') or '-'} added (Audible's series; '{n}' stays)")
        elif folder and fact(n)['folders'] == {folder} and any(same(a['name'], folder) for a in aud_series) and not any(same(y['name'], folder) for y in out):
            a = next(a for a in aud_series if same(a['name'], folder))
            add = {'name': canonical_series(lib, a['name'], book_authors, book_variant)[0], 'sequence': a.get('sequence')}
            if not any(same(y['name'], add['name']) for y in out):  # ADD only: 'Mistborn, Era 2' stays next to 'The Mistborn Saga'
                out.append(add); notes.append(f"'{add['name']}' #{add['sequence'] or '-'} added (folder and Audible name this series)")
    # user rule 2026-11-09: a series never mixes languages. A non-English book sits in a series that library books of ANOTHER language
    # hold, Audible does not list that series for this book (same edition) but lists its own series -> Audible's series replaces it
    # (Der Drachenbeinthron: 'Memory, Sorrow & Thorn' -> 'Das Geheimnis der Großen Schwerter'; Malice (French) -> 'Le livre des Terres Bannies')
    bl = map_language(book_lang)
    if bl and aud_series and book_lang_allowed(bl):
        for x in list(out):
            if listed(x['name']) or x not in out: continue
            langs_ = fact(x['name']).get('langs') or {}
            other = sum(v for l_, v in langs_.items() if l_ and l_ != bl)
            if not other: continue
            # an ENGLISH book only leaves a series that is (almost) entirely in another language (The Silmarillion in the German 'Middle Earth')
            if bl == 'English' and (other < 2 or langs_.get('English', 0) > 1): continue
            a = next((a for a in aud_series if a.get('name') and not same(a['name'], x['name'])), None)
            if not a: continue
            canon = canonical_series(lib, a['name'], book_authors, book_variant)[0]
            if same(canon, x['name']): continue  # an alias maps Audible's name back to this series: nothing to split
            i_ = out.index(x)
            if any(same(y['name'], canon) for y in out) or (bl == 'English' and any(listed(y['name']) for y in out if y is not x)):
                out.pop(i_)  # Audible's series is already there (English: another Audible-listed series of the book stays, the foreign one goes)
            else: out[i_] = {'name': canon, 'sequence': a.get('sequence') or x.get('sequence')}
            notes.append(f"'{x['name']}' -> '{canon}' #{a.get('sequence') or x.get('sequence') or '-'} ({other} book(s) of that series are in another language; Audible's {bl} series)")
    # big run 2026-11-28 ('The God Is Not Willing': 'Witness' #1 added next to 'Tales of Witness (Malazan Universe)' #1): an ADDED series whose
    # name a series the book already had holds as words, with the same number, is that series under a longer name - not added
    orig_ = [dict(y) for y in series]
    for y in [y for y in out if not any(same(y['name'], o['name']) for o in orig_)]:
        if y.get('sequence') and any(o is not y and not same(o['name'], y['name']) and re.search(r'\b' + re.escape(plain_(y['name'])) + r'\b', plain_(o['name']))
                                     and strip_lead0(str(o.get('sequence') or '')) == strip_lead0(str(y['sequence'])) for o in orig_) \
                and any(same(o['name'], z['name']) for o in orig_ for z in out if z is not y):
            # F616 (series loop SC8, Unsouled: 'Unwind Dystology' #3 alone, siblings 'Unwind' #1 / #2): the added name is Audible's, the
            # book's series folder and a library series of 2+ books, and the longer name is this book's alone (1 book, Audible does not
            # list it) - one form per series: the longer name goes, Audible's stays
            lo616 = [o for o in out if o is not y and not same(o['name'], y['name']) and re.search(r'\b' + re.escape(plain_(y['name'])) + r'\b', plain_(o['name']))
                     and strip_lead0(str(o.get('sequence') or '')) == strip_lead0(str(y['sequence']))]
            if folder and listed(y['name']) and same(y['name'], folder) and (fact(y['name']).get('n') or 0) >= 2 and lo616 \
                    and all((fact(o['name']).get('n') or 0) <= 1 and not listed(o['name']) for o in lo616):
                for o in lo616: out.remove(o)
                notes.append(f"'{lo616[0]['name']}' -> '{y['name']}' #{y['sequence']} (Audible's series = the book's folder, the library's other volumes use it)")
                continue
            out.remove(y)
            notes = [t for t in notes if not t.startswith(f"'{y['name']}' #")] + [f"'{y['name']}' #{y['sequence']} not added (the book's series holds that name with the same number)"]
    return out, notes

def tag_narrators(item_data):
    """Narrators the audio file's comment tag names exactly: 'Read by A & B' / 'Narrated by A, B' (the whole tag, person names only).
    Or []."""
    afs = [a for a in ((item_data or {}).get('media') or {}).get('audioFiles') or [] if not a.get('exclude')]
    if not afs: return []
    c = str(((afs[0].get('metaTags') or {}).get('tagComment')) or '').strip()
    m = re.fullmatch(r'(?i)(?:read|narrated|performed)\s+by\s+(.{3,120}?)\.?', c)
    if not m: return []
    names = [n.strip() for n in re.split(r'\s*(?:,|&|\band\b|\+)\s*', m.group(1)) if n.strip()]
    ok = lambda n: 2 <= len(n.split()) <= 4 and not re.search(r'\d|(?i:\b(?:the|of|cast|various|unabridged|edition)\b)', n)
    return names if names and len(names) <= 6 and all(ok(n) for n in names) else []

def folder_narrators(item_data):
    """Narrators named in the book folder '1 - Fool's Errand - Nick Taylor' / '... - A + B' (the downloader's naming): the folder
    cannot be overwritten by an ABS match, so it is evidence when ABS narrator and ASIN were replaced together."""
    base = str((item_data or {}).get('relPath') or '').replace('\\', '/').split('/')[-1]
    parts = [p.strip() for p in base.split(' - ')]
    from abs_series import is_role_credit as _irc, role_base as _rbase
    person = lambda n: 1 <= len(n.split()) <= 4 and not re.search(r'\d', n) and not re.search(
        r"\b(?:the|of|and|a|an|in|to|on|for|der|die|das|und|des)\b|^(?:The|Der|Die|Das|A|An)\s|(?i:\b(?:vol|volume|book|part|teil|band)\b)|\b[IVX]{2,}\b", n)
    if br := re.search(r'(?:\{[^{}]+\}\s*)+$', base):
        # user 2026-11-15: new folders '3 - The Hyena and the Hawk {Nicholas Guy Smith}' - the narrators in braces at the end
        # (one or several: '{Suzie Yeung} {Stephen Fu}', '{A, B}'); braces are the narrator syntax, a folder number is not needed
        raw = [x.strip() for g in re.findall(r'\{([^{}]+)\}', br.group(0)) for x in re.split(r'\s*\+\s*|\s*,\s*|\s+&\s+', g)]
        names = [_rbase(n) if _irc(n) else n for n in raw if n and not re.search(r'(?i)full cast|^\s*various\s*$', n)]  # F297: '{Various}' no narrator
        return names if names and all(person(n) for n in names) else []
    if len(parts) < 3 or not re.match(r'^(?:book\s*)?\d', parts[0], re.I): return []
    # everything after the title: '... - Brian Sutherland + Donald Katz - introduction' (a role suffix splits at ' - ' too, batch 84)
    tail = parts[-1]
    if len(parts) >= 4 and _irc(f"X - {parts[-1]}"): tail = ' - '.join(parts[-2:])  # the last part is only a role ('introduction')
    names = [n.strip() for n in re.split(r'\s*\+\s*|\s*,\s*|\s+&\s+', re.sub(r'\{[^}]*\}', '', tail)) if n.strip() and not re.search(r'(?i)full cast', n)]
    names = [_rbase(n) if _irc(n) else n for n in names]
    # '09 - Volume 09 - The Town of Strife II': the last part is a TITLE, not a narrator (regress wl01 2026-11-09) -> person names only
    # (person: function words only in lower case - 'Eric A. Shelman' is a name: an initial 'A.' is no article, batch 60; an article only first)
    if len(names) > 1 and '+' in tail:  # an explicit 'A + B' list is the downloader's narrator list: keep the person names in it
        return [n for n in names if person(n)]  # ('Casey Wayman + Mind Control and Manipulation Studio' -> Casey Wayman, batch 86)
    return names if names and all(person(n) for n in names) else []

def series_by_membership(lib, asin, host, book_authors, title=None, all_hits=False):
    """Audible lists no series for this product, but an Audible series of a library series of the same author has this book as a member
    - by ASIN, or by the same title (an older listing of the same book: 'The Black Company' is #1 of Audible's 'Chronicles of the Black
    Company'). Names are compared normalized ('The Chronicles ...' = 'Chronicles ...'). Returns (library series name, number) or None."""
    from abs_series import series_key as _k
    if not asin and not title: return None
    me, nt = {_first_author(', '.join(book_authors))}, normalize_title_text(title or '')
    hits = []
    for (l_, low), v in list(SERIES_FACTS.items()):
        if l_ != lib or not (v['authors'] & me) or v['n'] < (1 if all_hits else 2) or non_latin_name(v['name']): continue
        for s_asin in set().union(*[set(a) for t, a in list(SERIES_ASINS.items()) if _k(t) == _k(v['name'])] or [set()]):
            for a, q, t in (_series_members(host, s_asin) or []):
                if a == asin or (nt and normalize_title_text(t or '') == nt): hits.append((v['name'], q))
    hits = list(dict.fromkeys(h for h in hits if h[1]))
    if all_hits:  # one number per series, else that series is ambiguous
        by = {}
        for n_, q_ in hits: by.setdefault(n_, set()).add(q_)
        return [(n_, next(iter(qs))) for n_, qs in by.items() if len(qs) == 1]
    return hits[0] if len({h[0] for h in hits}) == 1 and len({h[1] for h in hits}) == 1 else None

SIBLING_FILE = os.path.join(SCRIPT_DIR, 'sibling_series.json')  # {asin: {'ts': iso, 'extra': [...]}}: series of other recordings (30 days)
SIBLING_CACHE, SIBLING_DAYS = {}, 30

def sibling_series(asin, domain, series_list, title, authors=None):
    """Cached wrapper (round 6 2026-11-08 was ~25 % slower: series lists + sibling products for every book): an ASIN is asked again
    after SIBLING_DAYS only."""
    with IO_LOCK:
        if not SIBLING_CACHE: SIBLING_CACHE.update(rw_json(SIBLING_FILE) or {'_': {}})
        c = SIBLING_CACHE.get(asin)
    if c:
        try:
            if datetime.now(timezone.utc) - datetime.fromisoformat(c['ts']) < timedelta(days=SIBLING_DAYS) and (c.get('v') == 2 or not authors): return c['extra']
        except (KeyError, ValueError): pass
    extra = _sibling_series(asin, domain, series_list, title, authors)
    if extra is None: return []  # F210 (parallel review round 2): a failed request was cached as 'no other recordings' for 30 days
    with IO_LOCK:
        SIBLING_CACHE[asin] = {'ts': datetime.now(timezone.utc).isoformat(timespec='seconds'), 'extra': extra, 'v': 2 if authors else 1}
    return extra

def _sibling_series(asin, domain, series_list, title, authors=None):
    """Series of OTHER recordings of the same work: Audible lists the new Lucy Tregear recording of 'Ship of Magic' only in 'Liveship
    Traders'; the older recording in the same Audible series list (same title, same number) is also 'Realm of the Elderlings' #4.
    A series belongs to the work, not the recording. Returns extra series dicts like md_raw['series'] (name, part, asin)."""
    host = AUDIBLE_API_HOSTS.get(domain or 'www.audible.com')
    have = {(s.get('name') or '').strip().lower() for s in series_list or []}
    extra, nt, failed_ = [], normalize_title_text(title or ''), False
    for s in series_list or []:
        if not s.get('asin') or not host: continue
        mem_ = _series_members(host, s['asin'])
        if mem_ is None: failed_ = True  # F210
        for a, q, t in (mem_ or []):
            if a == asin or _seq_num(q) != _seq_num(s.get('part')) or normalize_title_text(t or '') != nt: continue
            p = get_audible_api(a, domain)
            if p is None: failed_ = True  # F210
            for x in ((p or {}).get('meta_raw') or {}).get('series') or [] if isinstance(p, dict) else []:
                nm = (x.get('name') or '').strip()
                if nm and nm.lower() not in have:
                    have.add(nm.lower()); extra.append({'name': nm, 'part': x.get('part'), 'asin': x.get('asin'), 'sibling': a})
    if not extra and host and authors and nt:
        # the series list holds only THIS edition (the full-cast 'Tiffany Aching' list has no standard recordings): other recordings of
        # the same title by the same author from the catalog search, e.g. the standard 'The Wee Free Men' = Discworld #30 (2026-11-09)
        throttle('audible_api', host)
        try:
            r = requests.get(f"https://{host}/1.0/catalog/products", params={"title": title, "author": authors[0], "num_results": 20,
                             "response_groups": "series,contributors,product_desc,product_attrs"}, headers={"User-Agent": FIXED_USER_AGENT, "Accept": "application/json"}, timeout=15)
            prods = (r.json().get('products') or []) if r.status_code == 200 else None
        except (requests.RequestException, ValueError): prods = None
        if prods is None: failed_, prods = True, []  # F210
        for p in prods:
            if p.get('asin') == asin or normalize_title_text(p.get('title') or '') != nt: continue
            if not match_author(authors, ', '.join(a_.get('name') or '' for a_ in p.get('authors') or [])): continue
            if is_boxset_title(p.get('title') or ''): continue
            for x in p.get('series') or []:
                nm = (x.get('title') or '').strip()
                if nm and nm.lower() not in have:
                    have.add(nm.lower()); extra.append({'name': nm, 'part': aud_part(x.get('sequence')), 'asin': x.get('asin'), 'sibling': p.get('asin')})
    return None if (failed_ and not extra) else extra  # F210: nothing found AND a request failed = unknown (not cached)

def canonical_series(lib, name, book_authors, book_variant=None):
    """canonical_series_raw without a format label in the result: an old series index / alias may still hold Audible's
    'The Sword of Shannara (Unabridged)' (lock check 2026-11-15)."""
    out = _canonical_series_raw(lib, name, book_authors, book_variant)
    if out and isinstance(out, tuple) and isinstance(out[0], str):
        from abs_series import strip_series_format as _ssf
        return (_ssf(out[0]),) + tuple(out[1:])
    return out

def _canonical_series_raw(lib, name, book_authors, book_variant=None):
    """Map a series name delivered by Audible to the name used in ABS:
    1. series_aliases.json (merges done earlier), 2. an existing ABS series with the same normalized
    name, same edition and a shared author. Prevents Audible from splitting series again."""
    from abs_series import series_key, series_variant, author_key
    if target := SERIES_ALIASES.get(lib, {}).get(name): return target, 'alias'
    idx_key = f"{','.join(sorted(series_variant(name)))}|{series_key(name)}"
    ent = SERIES_INDEX.get(lib, {}).get(idx_key)
    # Only map if exactly one ABS series has this normalized name and the Audible name itself doesn't exist
    # ('Dune' and 'The Dune Sequence' both exist -> keep 'Dune')
    if ent and len(ent.get('names', [])) == 1 and name not in ent['names'] \
            and ({author_key(a) for a in book_authors} & set(ent.get('authors', []))):
        return ent['name'], 'existing'
    if book_variant and not series_variant(name):  # 'The DemonWars Saga' for a dramatized book: the library's dramatized series of that name
        ent = SERIES_INDEX.get(lib, {}).get(f"{','.join(sorted(book_variant))}|{series_key(name)}")
        if ent and len(ent.get('names', [])) == 1 and ({author_key(a) for a in book_authors} & set(ent.get('authors', []))):
            return ent['name'], 'existing'
    return name, None

def non_latin_name(name):
    """Series name that is not English/German: non-Latin script (Japanese, Korean, Cyrillic ...) or French/Spanish/... function words
    ('Les Annales de la Compagnie Noire'). User rule 2026-11-08: series names are English or German."""
    from abs_series import foreign_series_name
    return foreign_series_name(str(name or ''))

def non_latin_script(name):
    """Only a non-Latin SCRIPT (no doubt it is not an English/German name; a French-looking name may be a real English series name)."""
    return any(c.isalpha() and 'LATIN' not in unicodedata.name(c, '') for c in str(name or ''))

SEQ_WORKS = {}  # (lib, series name lower, number, language) -> normalized titles (junk numbers: abs_series.distinct_works >= 3)

def strip_lead0(q):
    """'08' -> '8', '0.5' stays '0.5' (lstrip('0') made it '.5'), '0' stays '0'."""
    return re.sub(r'^0+(?=\d)', '', str(q))

def clash_seq(lib, name, seq, lang):
    """Two or more different WORKS of the same language hold this number in this series ('First Law World' #1 = The Blade Itself and
    A Little Hatred: the umbrella series took the sub-series numbers)."""
    from abs_series import distinct_works
    q = str(seq or '').strip()
    return bool(q) and distinct_works(SEQ_WORKS.get((lib, str(name or '').strip().lower(), q, map_language(lang) or ''), ())) >= 2

def junk_seq(lib, name, seq, lang):
    """Three or more different WORKS of the same language hold this number in this series ('Shannara (Chronological Order)' #1 on 4
    books, three Publisher's Packs at #1): the number is no information."""
    from abs_series import distinct_works
    q = str(seq or '').strip()
    return bool(q) and distinct_works(SEQ_WORKS.get((lib, str(name or '').strip().lower(), q, map_language(lang) or ''), ())) >= 3

def folder_series_name(item_data, name):
    """The series name is only a folder of the book's path (ABS 'folder structure' metadata), e.g. relPath
    'Robin Hobb/Elolaivat/1 - Ship of Magic' -> 'Elolaivat'. The first folder (author) does not count."""
    parts = [p.strip().lower() for p in str((item_data or {}).get('relPath') or '').replace('\\', '/').split('/') if p.strip()][:-1]
    return bool(name) and str(name).strip().lower() in parts[1:]

def series_in_library(lib, name, authors=None, exact=False):
    """An ABS series with this normalized name (same edition) exists in the library (series_index.json, written by the series
    task); with authors: and it holds a book of one of these authors."""
    from abs_series import series_key, series_variant, author_key
    ent = SERIES_INDEX.get(lib, {}).get(f"{','.join(sorted(series_variant(name)))}|{series_key(name)}")
    if not ent or (exact and name not in (ent.get('names') or [ent.get('name')])): return False
    return not authors or bool({author_key(a) for a in authors} & set(ent.get('authors', [])))

def certainty_score(search_title, authors, narrators, abs_dur, publisher, year, abs_series, aud, hc=None, asin_from_search=False, review_open=False):
    """0-100: how sure are we that the product behind the ASIN is THIS book. Parts are the independent pieces of evidence:
    title 25, author 20, runtime 20 (±2 min) / 10 (inside tolerance), narrator 12, series/volume number 10, publisher+year 8, Hardcover ISBN/ASIN confirmation 5.
    Deductions: ASIN found by search -5, ratings of another edition -20, open review entry -15. Returns (score, {part: points})."""
    if not aud or not aud.get('title_raw'): return 0, {'no Audible product': 0}
    parts = {}
    t = max(search_match_score(search_title, aud['title_raw'], aud.get('subtitle_raw')), title_similarity(clean_title(search_title), clean_title(aud['title_raw'])))  # (F209 taken back: no effect on its case, lower scores elsewhere)
    parts['title'] = round(25 * min(1.0, t))
    # 2026-11-29 (Howling Dark, 55): the file's tags had author and narrator swapped - the run fixes that, the score counted it as a
    # mismatch. A name the book carries in the other field is the same evidence: it counts (Audible's values are never copied in - that
    # would make every score 100)
    a_str_ = ', '.join(aud.get('authors_raw') or [])
    parts['author'] = 20 if match_author(authors, a_str_) or (narrators and match_author(list(narrators), a_str_)) else 0
    rt = aud.get('runtime_sec')
    parts['runtime'] = 0 if not (abs_dur and rt) else 20 if abs(abs_dur - rt) <= 120 else 10 if not runtime_mismatch(abs_dur, rt) else 0
    n = lambda xs: {_k_ for x in (xs or []) if x and (_k_ := name_key(x))}
    parts['narrator'] = 12 if (n(narrators) | n(authors)) & n(aud.get('narrators_raw')) else 0
    cand_series = (aud.get('meta_raw') or {}).get('series')
    num = volume_of(aud['title_raw'], aud.get('subtitle_raw')) & extract_volume(search_title) if (volume_of(aud['title_raw'], aud.get('subtitle_raw')) and extract_volume(search_title)) else set()
    # code loop 2026-12-01 (F147): the SAME series with the same number - any equal number of two different series gave the 10 points
    parts['number'] = 10 if num or any(an is not None and an == cn and ak == ck for ak, an in _series_pairs(abs_series) for ck, cn in _series_pairs(cand_series)) else 0
    cp, cy = ((aud.get('meta_raw') or {}).get('publisher') or {}).get('name'), str(parse_release_year((aud.get('meta_raw') or {}).get('releaseDate')) or '')
    parts['publisher+year'] = 8 if cp and publisher and cy and year and plain_key(cp) == plain_key(publisher) and cy == ((m_y := re.search(r'\b(1[5-9]\d\d|20\d\d)\b', str(year))) and m_y.group(1)) else 0  # ('July 16, 2019' is 2019)
    parts['hardcover'] = 5 if hc and hc.get('source') in ('ISBN', 'ASIN') else 0
    score = sum(parts.values())
    if asin_from_search: score -= 5; parts['asin from search'] = -5
    if aud.get('related_edition'): score -= 20; parts['other edition'] = -20
    if review_open: score -= 15; parts['open review entry'] = -15
    return max(0, min(100, score)), parts

def asin_plausibility(abs_title, abs_authors, aud_title, aud_sub, aud_authors, abs_narrators=(), aud_narrators=(), abs_dur=None, aud_dur=None):
    """Deterministic check (no LLM): does the product behind the ASIN look like THIS book?
    Returns (verdict, reasons): 'wrong' = title AND author contradict (the ASIN belongs to another book), 'suspicious' = one of them is off, 'ok'."""
    t = max(search_match_score(abs_title, aud_title, aud_sub), title_similarity(clean_title(abs_title), clean_title(aud_title or "")))
    auth = match_author(abs_authors, ", ".join(aud_authors or [])) if (abs_authors and aud_authors) else None  # None = cannot tell
    reasons = [f"title {t:.2f}", "author " + {True: "✓", False: "✗", None: "?"}[auth]]
    if t < 0.5 and auth is False:
        # code loop 2026-12-01 (F125): letters a-z only folded every name in another script ('花澤香菜', 'Иван') to '' - two different
        # such narrators were 'the same' and a wrong ASIN passed as 'asin_ok_metadata_differs'; name_key keeps their own characters
        narr_hit = bool({k for n in abs_narrators or [] if n and (k := name_key(n))} & {k for n in aud_narrators or [] if n and (k := name_key(n))})
        if narr_hit and abs_dur and aud_dur and abs(abs_dur - aud_dur) <= 120:  # same recording: the ASIN is right, ABS title/author are what is off
            return "asin_ok_metadata_differs", reasons + ["narrator ✓", "runtime ±2 min"]
        return "wrong", reasons
    if t < 0.45 and auth is True and abs_dur and aud_dur and abs(abs_dur - aud_dur) > 300 and len(normalize_title_text(abs_title or '')) >= 6:
        # user 2026-11-24 ('Phantom Deadfall' with the ASIN of 'Black Labyrinth', same author and narrator, 25 min off): another book
        # of the same author - its ratings stood in the description. The same recording (runtime +-5 min) keeps its ASIN.
        return "wrong", reasons + [f"runtime {abs(abs_dur - aud_dur) // 60:.0f} min off"]
    if (t < 0.5 and auth is not True) or (auth is False and t < 0.85): return "suspicious", reasons
    return "ok", reasons

def language_verdict(abs_title, abs_narrators, aud, lang_locked, abs_series_names=(), abs_dur=None):
    """ABS and Audible language differ. 'asin_wrong' if the ASIN belongs to another language edition
    (language locked, title doesn't match, or no common narrator), else 'abs_wrong'."""
    if lang_locked: return 'asin_wrong'
    aud_t, aud_s = aud.get('title_raw') or '', aud.get('subtitle_raw') or ''
    sim = max(title_similarity(abs_title, aud_t), title_similarity(abs_title, f"{aud_t} {aud_s}"))
    if sim < 0.6: return 'asin_wrong'
    # Same title in both languages ('Dune', 'Blood Moon'): narrator and series decide
    norm = lambda n: name_key(n)
    a_narr, b_narr = set(narr_keys(abs_narrators or [])), set(narr_keys(aud.get('narrators_raw') or []))  # F489 (round 44): placeholders prove nothing
    if a_narr and b_narr: return 'abs_wrong' if a_narr & b_narr else 'asin_wrong'
    from abs_series import series_key
    a_ser = {series_key(x) for x in abs_series_names if x}
    b_ser = {series_key(x.get('name') or '') for x in ((aud.get('meta_raw') or {}).get('series') or []) if x.get('name')}
    if a_ser and b_ser and not a_ser & b_ser: return 'asin_wrong'
    # F343 (parallel review round 10): a series name is the same in both languages (Dune, Eragon, Witcher) - without a narrator it says the
    # LANGUAGE of ABS is wrong only when the runtime is the same recording (+-2 min); a clearly other length = another language edition
    rt_ = float(aud.get('runtime_sec') or 0)
    if a_ser and b_ser:  # F350: only here (no series / narrator evidence stays 'unclear'); up to 10 min = the same recording (other master)
        return 'asin_wrong' if (abs_dur and rt_ and abs(float(abs_dur) - rt_) > 600) else 'abs_wrong'
    return 'unclear'

def volume_conflict(abs_title, aud_title, aud_sub):
    """True if ABS and Audible name different volume numbers ('Vol. 9' vs 'Vol. 18') -> wrong ASIN."""
    a = extract_volume(abs_title or '')
    b = volume_of(aud_title, aud_sub)
    return bool(a and b and not a & b)

def title_number_conflict(abs_title, abs_series, aud_title):
    """The two TITLES are the same series title with another number: 'Death: Genesis 7: An Isekai LitRPG' vs Audible 'Death: Genesis 3:
    An Isekai LitRPG', 'Tanya the Evil, Vol. 14' vs 'Vol. 1' (2026-11-25: an outside ABS match gave both new books the ASIN of the earlier
    volume - same narrator, runtime within 2 min, so same_recording() treated it as a numbering difference). Only when the number sits in
    BOTH main titles, the titles are equal without their numbers and ABS's own series number is the one in the ABS title. A numbering
    difference in the SUBTITLE / series field ('Book 8' vs 'Book 7', Murderbot) stays allowed."""
    nums = lambda t: {strip_lead0(x) for x in re.findall(r'(?<![\d.])(\d{1,4})(?![\d.])', re.sub(r'(?i)\((?:un)?abridged\)|\b(?:19|20)\d\d\b', ' ', t or ''))}
    a, b = nums(abs_title), nums(aud_title)
    if not a or not b or a & b: return False
    skel = lambda t: re.sub(r'\s+', ' ', re.sub(r'\d+', ' ', normalize_title_text(t or ''))).strip()
    if not skel(abs_title) or skel(abs_title) != skel(aud_title): return False
    own = {strip_lead0(str(x.get('sequence')).strip()) for x in (abs_series or []) if x.get('sequence') not in (None, '')}
    return bool(own & a)

def title_is_series_name(title, abs_series, aud_title, aud_series):
    """The ABS title is EXACTLY the name of its own series (file tags with only the series: 'Ends of Magic' for book 4 'Anarchist'), Audible's
    title is another one, and Audible files this product under the same series with the same number. Then the ABS title carries no
    information and Audible's title belongs to the book."""
    t = normalize_title_text(title or '')
    if not t or not aud_title or normalize_title_text(aud_title) == t: return False
    if normalize_title_text(aud_title).startswith(t + ' '):
        # 'Beware of Chicken: A Xianxia Cultivation Novel' = marketing, the ABS title stays; 'The Remaining: Trust' (#7, 2026-11-26) = the real title
        rest = re.sub(r'^[\W_]+', '', aud_title[len(re.match(r'(?i)^.*?' + r'\W*'.join(map(re.escape, t.split())), aud_title).group(0)):]) \
            if re.match(r'(?i)^.*?' + r'\W*'.join(map(re.escape, t.split())), aud_title) else ''
        if not rest or re.match(r'(?i)^(?:an?\s|book\s*\d|vol(?:ume|\.)?\s*\d|part\s*\d|\d)', rest) \
                or re.search(r'(?i)\b(?:novels?|novellas?|series|saga|litrpg|gamelit|cultivation|adventures?|fantasy|thriller|stories|story|tales?|edition)\b', rest):
            return False
    theirs = {p for p in _series_pairs(aud_series) if p[1] is not None}
    if not any(normalize_title_text(x.get('name') or '') == t for x in (abs_series or [])):
        # F629 (pre-embed check 2026-12-08, 'Mistborn' #1 of 'The Mistborn Saga' = Audible 'The Final Empire' + 'Mistborn Book 1'): the
        # title is the series' name without its article / series word (the series key) - only when THAT series holds this number on Audible
        tk629 = _series_pairs([{'name': title}])
        return bool(tk629) and any(p[1] is not None and p[0] == tk629[0][0] and p in theirs for p in _series_pairs(abs_series))
    return any(p[1] is not None and p in theirs for p in _series_pairs(abs_series))

def sibling_casts629(lib_id, key, series):
    """F629 (pre-embed check 2026-12-08, Illuminae: 3 of the 11 names; Gemina / Obsidio carry Audible's whole cast): the series' other
    library volumes with an Audible cast (3+ people) ALL carry that whole cast (at least one such volume) - the library's form for the
    series is Audible's full list."""
    seen, ok = set(), 0
    for x in series or []:
        nm = str((x or {}).get('name') or '').strip()
        for b in SERIES_BOOKS.get((lib_id, nm.lower())) or [] if nm else []:
            if b.get('key') == key or b.get('key') in seen: continue
            seen.add(b.get('key'))
            an = narr_keys((((SOURCE_STATE.get(b.get('key')) or {}).get('aud')) or {}).get('narrators_raw'))
            if len(an) < 3: continue
            if not an <= narr_keys([s_.strip() for s_ in str(b.get('narr') or '').split(', ') if s_.strip()]): return False
            ok += 1
    return ok >= 1


def range_clash629(lib_id, name, seq, title, aud):
    """F629 (pre-embed check 2026-12-08, 'Working for Bigfoot' 'The Dresden Files #1-3', Audible: the series without a number): a range
    number ('1-3') on a book that is no box set / omnibus / pack (ABS title, Audible's title and subtitle) while OTHER library books of
    the series hold single numbers inside that range (Storm Front #1) - the range is wrong. The caller checks: same recording, Audible's
    own number is no range; the number becomes Audible's (or none)."""
    m = re.fullmatch(r'\s*(\d+)\s*[-\u2013]\s*(\d+)\s*', str(seq or ''))
    if not m or not 0 < int(m.group(2)) - int(m.group(1)) <= 20: return False
    at, asub = str((aud or {}).get('title_raw') or ''), str((aud or {}).get('subtitle_raw') or '')
    if is_boxset_title(title or '') or is_boxset_title(at) or is_boxset_subtitle(asub) \
            or re.search(r"(?i)\b(?:pack|omnibus|collection|complete|bundle|books?\s+\d+\s*[-\u2013&,]|box|trilog\w*|duolog\w*)\b", f"{title or ''} {at} {asub}"):
        return False
    own = normalize_title_text(title or '')
    return any({t_.split('|')[0] for t_ in SEQ_TITLES.get((lib_id, str(name or '').strip().lower(), str(q)), ())} - {own}
               for q in range(int(m.group(1)), int(m.group(2)) + 1))


def same_recording_loose(abs_dur, abs_narrators, aud, share=0.02):
    """F445 (shadow test 2026-12-03, 13 books: At All Costs 11 min, The Skies of Pern 16 min, Throne of Glass 15 min on 15-30 h): the
    recording details (narrators, publisher, year, abridged) need the SAME recording - EDITION_FILL_MIN (10 min) called a confirmed long
    recording 'another one'. Also the same: runtime within share (2 %) AND a shared real narrator (no Full Cast / Various)."""
    if not (abs_dur and aud and aud.get('runtime_sec')) or abs(abs_dur - aud['runtime_sec']) > share * aud['runtime_sec']: return False
    n = lambda xs: {k for x in (xs or []) if x and (k := name_key(x)) and k not in NARR_PLACEHOLDERS}
    return bool(n(abs_narrators) & n(aud.get('narrators_raw')))


def same_recording(abs_dur, abs_narrators, aud):
    """Same recording: runtime within 2 min AND a shared narrator. Then a differing volume NUMBER is a numbering scheme difference
    ('Book 8' in ABS vs 'Book 7' on Audible), not a wrong ASIN."""
    if not (abs_dur and aud and aud.get('runtime_sec') and abs(abs_dur - aud['runtime_sec']) <= 120): return False
    # code loop 2026-11-30 (F96): a name in another script ('花澤香菜', 'Иван') gives an EMPTY key - two different such narrators matched
    n = lambda xs: {k for x in (xs or []) if x and (k := name_key(x))}
    if n(abs_narrators) and n(abs_narrators) <= {'fullcast', 'variousnarrators', 'various', 'multiplenarrators', 'variousreaders'} \
            and len(aud.get('narrators_raw') or []) >= 3:
        return True  # user 2026-11-24 ('I Know A Place' {Full Cast}): ABS names no person, Audible lists the cast - runtime decides
    return bool(n(abs_narrators) & n(aud.get('narrators_raw')))

TMP_AUDIO_RE = re.compile(r'(?i)\.(?:tmp|temp|part|partial|crdownload)(?:\.[a-z0-9]{2,4})?$|\.tmp\.')

def nested_book_folders(key, title, item_data):
    """Book folders INSIDE this book's folder (user 2026-11-15: Slimes Vol. 7 held copies of Vol. 9-12 - ABS added them to Vol. 7,
    2038 instead of 396 min): review list, nothing is moved by the script. Returns the subfolder names."""
    afs = (item_data.get('media') or {}).get('audioFiles') or []
    subs = sorted({str((a.get('metadata') or {}).get('relPath') or '').replace('\\', '/').rsplit('/', 1)[0] for a in afs
                   if '/' in str((a.get('metadata') or {}).get('relPath') or '').replace('\\', '/')})
    books = [x for x in subs if re.search(r'(?i)^(?:.*/)?(?:\d+(?:\.\d+)?\s*-\s|.*\b(?:vol(?:ume)?|book|band|teil)\s*\d)', x)]
    if books:
        logging.info(f"      -> ⚠️ Other book folders inside this book's folder: {', '.join(books)} - review list")
        add_review(key, title, 'nested', ', '.join(books), "other book folders lie inside this book's folder; ABS counts their audio as part of this book - "
                   "move them out (next to this folder) or delete copies")
    return books

def exclude_temp_tracks(iid, key, title, item_data):
    """A half-written copy next to the real audio file ('... Book 3.tmp.mp4' of an aborted conversion, 2026-11-15: The Hyena and the
    Hawk showed 1993 min instead of 1014) is excluded from playback via ABS's own track list (the file is NOT deleted) and goes on the
    review list. Returns the duration without it (None = nothing to do)."""
    afs = (item_data.get('media') or {}).get('audioFiles') or []
    name = lambda a: (a.get('metadata') or {}).get('filename') or ''
    tmp = [a for a in afs if not a.get('exclude') and TMP_AUDIO_RE.search(name(a))]
    real = [a for a in afs if a not in tmp and not a.get('exclude')]
    if not tmp and (old_ := [name(a) for a in afs if a.get('exclude') and TMP_AUDIO_RE.search(name(a))]):
        # loop 2026-11-30 (F82): an excluded temporary copy still lies in the folder - the review entry stays (the sweep keeps what is
        # seen in this run); once the file is gone the entry is swept like any other finished one
        add_review(key, title, 'tmpfile', ', '.join(old_), 'a temporary copy of an aborted conversion/download lies next to the real audio file; it is '
                   'excluded from playback - delete the file in the book folder')
    if not tmp or not real: return None
    dur = sum(float(a.get('duration') or 0) for a in real)
    names = ', '.join(name(a) for a in tmp)
    logging.info(f"      -> 🧹 Temporary audio file next to the real one: {names} - excluded from playback{' (DRY_RUN: would be)' if DRY_RUN else ''}, "
                 f"the file is not deleted (duration without it: {format_time(dur)})")
    add_review(key, title, 'tmpfile', names, 'a temporary copy of an aborted conversion/download lies next to the real audio file; it is '
               'excluded from playback - delete the file in the book folder')
    if not DRY_RUN:
        order = sorted(afs, key=lambda a: (a.get('index') if a.get('index') not in (None, -1) else 10 ** 6, name(a)))
        try:
            r = abs_session.patch(f"{ABS_URL}/api/items/{iid}/tracks", json={'orderedFileData': [{'ino': a['ino'], 'exclude': bool(a in tmp or a.get('exclude'))} for a in order]}, timeout=30)
            if r.status_code != 200: logging.warning(f"        Track list not updated (HTTP {r.status_code})")
            else: abs_session.post(f"{ABS_URL}/api/items/{iid}/scan", timeout=60)  # ABS recomputes the duration on a rescan
        except requests.RequestException as e: logging.warning(f"        Track list not updated: {e}")
    return dur

def joined_authors_split(authors, aud_authors, narrators):
    """F167: author names joined in ONE field ('Cressida Cowell/David Tennant', 'A; B') -> the real authors, or None. Parts that are the
    book's narrators are dropped; every remaining part must match one of Audible's authors of the same product."""
    parts = [p.strip() for a in authors or [] for p in re.split(r'\s*[/;]\s*', str(a or '')) if p.strip()]
    if len(parts) <= len(authors or []): return None  # nothing joined
    narr_k = {k for n in narrators or [] if (k := name_key(n))}
    aud_s = ', '.join(aud_authors or [])
    # F487 (round 44): a narrator part that is also one of Audible's authors stays (Good Omens: Neil Gaiman writes and narrates)
    real = list(dict.fromkeys(p for p in parts if name_key(p) not in narr_k or (aud_s and match_author([p], aud_s))))
    if not real or not aud_s or not all(match_author([p], aud_s) for p in real): return None
    return real

def verified_recording(abs_dur, abs_narrators, abs_authors, aud):
    """Same recording, also for NEW books whose file tags lack the narrator (2026-11-15: 'Among the Burning Flowers' had only author and
    title, so its cover was never replaced): runtime ±2 min and a shared narrator - or, WITHOUT any ABS narrator, a matching author
    (or the author field holding Audible's narrator: 'Of Empires and Dust' had the narrator as author)."""
    if same_recording(abs_dur, abs_narrators, aud): return True
    if not (abs_dur and aud and aud.get('runtime_sec') and abs(abs_dur - aud['runtime_sec']) <= 120): return False
    if any(n for n in (abs_narrators or [])): return False
    n = lambda xs: {_k_ for x in (xs or []) if x and (_k_ := name_key(x))}
    return bool(abs_authors and (match_author(abs_authors, ', '.join(aud.get('authors_raw') or [])) or n(abs_authors) & n(aud.get('narrators_raw'))))

def new_book_title_ok(abs_t, aud_t, folder_t=None):
    """A NEW book takes Audible's title of the verified recording - except when Audible only appends marketing words without a number
    ('Beware of Chicken 2' + ': A Xianxia Cultivation Novel'); 'Konosuba' -> 'Konosuba: ..., Vol. 13' (the number) is taken.
    import 2026-11-27 'Space Team (Unabridged)' + Audible 'Space Team: The Time Titan of Tomorrow': the appended words ARE the book's
    title when the folder names exactly them ('08 - The Time Titan of Tomorrow {Phil Thron}') - the file tag held only the series name."""
    a, b = normalize_title_text(abs_t), normalize_title_text(aud_t)
    if a and b.startswith(a + ' ') and not re.search(r'\d', b[len(a):]):
        f = normalize_title_text(folder_t or '')
        return bool(f) and f != a and b[len(a):].strip() == f
    return True

def folder_book_title(item_data):
    """Title part of the book folder ('13 - The King's Secret - Saskia Maarleveld' -> 'The King's Secret'): a search fallback when the
    ABS title (file tags) is only the series name ('Zero Enigma', 'Konosuba', 'Dogs of War') or messy ('Roots of Chaos, BK 0.5 - ...')."""
    base = str((item_data or {}).get('relPath') or '').replace('\\', '/').split('/')[-1]
    t = re.sub(r'\{[^}]*\}', '', base)
    # F412 (shadow test 2026-12-03): a range prefix '01-02 - Mage Errant - Publisher's Pack' is ONE prefix (left '02 - Mage Errant ...');
    # a number chain without the ' - ' after it stays as before ('11-22-63')
    t = re.sub(r'(?i)^\s*(?:book\s*)?\d+(?:\.\d+)?(?:-\d+(?:\.\d+)?(?=\s+-\s))?(?:\s+-\s*|\s*-\s+)', '', t).strip()  # (round 67: '11-22-63' stays)
    parts = [x.strip() for x in t.split(' - ') if x.strip()]
    if len(parts) >= 2 and folder_narrators(item_data) and not re.search(r'\{[^}]*\}\s*$', base): parts = parts[:-1]  # '{Narrator}' is gone already
    t = ' - '.join(parts).strip()
    if not t or re.fullmatch(r'(?i)(?:vol(?:ume)?\.?|book|part|teil|band)\s*\d+', t): return None
    return t

# F612 (field loop titles round 14): what the book-folder naming replaces - the download folders' '[' / ']' for '(' / ')' and the rename's
# safe() (backup_before_rename_20261117 / abs_verify abs_import_plan.safe: ': ' -> ' - ', a glued ':' -> '-', '\\ / * ? " < > |' -> '_')
_BRACKETS612 = str.maketrans({'[': '(', ']': ')'})

def folder_safe612(t):
    """F612: a title in the book-folder naming's form ('Re:ZERO' -> 'Re-ZERO', 'AC/DC' -> 'AC_DC', 'Enemy A[n]t' = 'Enemy A(n)t') - two titles
    with the same folder form differ only by characters the folder name cannot keep."""
    t = unicodedata.normalize('NFC', str(t or '')).translate(_BRACKETS612)
    t = re.sub(r'\s*:\s+', ' - ', t).replace(':', '-')
    t = re.sub(r'[\\/*?"<>|]', '_', t).strip(' .-')
    return re.sub(r'\s+', ' ', t)

def folder_title_spelling(title, aud_title, aud_sub=None, item_data=None, series=None):
    """F410 (shadow test 2026-12-03): without file tags ABS takes the title from the book folder ('A Thousand Li - The Fourth Wall',
    'How Do You Live', 'Quitters, Inc') - a folder name holds no ':' / '?' / '/' / a trailing '.' and separates with ' - '. The ABS
    title IS the folder title and differs from Audible's title of the recording ONLY by such folder characters -> Audible's title;
    title + ': ' + subtitle when the folder held both (a format-label subtitle 'Light Novel' is left out). Case, brackets, apostrophes
    and words count ('Feet of Clay' vs 'Feet Of Clay', 'Vol.' vs 'Volume', '(Binaural)', 'Armour' vs 'Armor' stay - library check: 18
    case / bracket-only changes otherwise). A pure series label ('X, Volume 5') is the series' own form (harmonize_series_titles) - only
    its folder form 'X - Volume 5' changes. Returns the new title or None.
    F612 (field loop titles round 14): the folder sanitising's other characters count as well - '[' / ']' for '(' / ')' (the download folder
    'Enemy A[n]t the Gates' gave the title; Audible B0D4W3331P 'Enemy A(n)t the Gates') and the folder naming's own replacements
    (folder_safe612: ': ' -> ' - ', a glued ':' -> '-', '\\ / * ? " < > |' -> '_'). A title that differs from Audible's ONLY by '[]' for '()'
    is that folder form even when the book folder was renamed since (no folder evidence needed)."""
    # format labels go like in the last title step ('Mushoku Tensei: Jobless Reincarnation (Light Novel), Vol. 26')
    fmt = lambda x: re.sub(r'\s+,', ',', re.sub(r'(?i)\s*\((?:unabridged|ungek(?:ü|ue)rzt|light novel|novel)\)(?=\s*(?:[,:]|$|\s))', '', x or '')).strip()
    ft = folder_book_title(item_data) if item_data else None
    br_ = lambda x: unicodedata.normalize('NFC', x or '').strip().translate(_BRACKETS612)
    if title and aud_title and ('[' in title or ']' in title) and fmt(aud_title) and br_(title) == br_(fmt(aud_title)) != unicodedata.normalize('NFC', title).strip():
        ft = title  # F612: only '[]' for '()' - the folder form of Audible's title, the series-label guard below as for the folder title
    if not (title and aud_title and ft) or title.strip() != ft.strip(): return None
    wk = lambda x: re.sub(r'\s+', ' ', re.sub(r'[?*"<>|_]|(?:\.|…)+\s*$', '', re.sub(r'[:/\\]|\s[-–]\s', ' ', unicodedata.normalize('NFC', x or '').translate(_BRACKETS612)))).strip()
    same = lambda x, y: wk(x) == wk(y) or folder_safe612(x) == folder_safe612(y)  # F612: 'AC/DC' -> folder 'AC_DC', 'Re:ZERO' -> 'Re-ZERO'
    a, s = fmt(aud_title), (aud_sub or '').strip()
    if not a: return None
    if same(a, title): new = a
    elif s and (wk(f"{a} {s}") == wk(title) or folder_safe612(f"{a}: {s}") == folder_safe612(title)):
        new = a if re.fullmatch(r'(?i)\(?(?:light novel|novel|unabridged|ungek(?:ü|ue)rzt)\)?', s) else f"{a}: {s}"
    else:
        # Audible's title = the folder title + ': ' + a genre tagline ('The Land: Predators: A LitRPG Saga', 'A Thousand Li: The Third Cut: A
        # Xianxia Cultivation Novel') - the head in Audible's spelling (a new book never takes the tagline, new_book_title_ok)
        from abs_series import marketing_subtitle as _mks0
        tl_ = lambda x: _mks0(x) or (re.match(r'(?i)^an?\s', x) and re.search(r'(?i)(?:litrpg|gamelit|progression|cultivation|xianxia|wuxia|isekai|dungeon[- ]core)', x))
        new = next((a[:m.start()].strip() for m in re.finditer(r'\s*:\s+', a) if same(a[:m.start()], title) and tl_(a[m.end():].strip())), None)
        if not new: return None
    if series:
        # a label whose FORM would change ('X Volume 5' -> 'X: Volume 5') is the series task's business (no ping-pong); the name's
        # punctuation alone may change ('Death - Genesis 6' -> 'Death: Genesis 6'), the folder form 'X - Volume 5' always (F417)
        from abs_series import series_label as _sl
        lb, lb_n = _sl(title, series), _sl(new, series)
        if lb and not lb[0].rstrip().endswith(('-', '–')) and (not lb_n or lb_n[2] != lb[2]): return None
    return new if new != title.strip() else None

# F412 (shadow test 2026-12-03): the book folder's number prefix ('08.5 - Amongst the Fallen', '01-02 - Mage Errant - Publisher's Pack',
# '04 - Theft of Decks 4'): ABS leaves it in the title when the folder sits directly in the author folder or the number is a range.
# At most 3 digits before the separator ('1636 - The Saxon Uprising' is a title, F248)
RE_FOLDER_PREFIX = re.compile(r'^(\d{1,3}(?:\.\d+)?(?:-\d{1,3}(?:\.\d+)?)?)\s+-\s+(?=\S)')

def folder_prefix_title(title, item_data):
    """F412: the title starts with exactly the number prefix its book folder starts with -> (title without it, the number without
    zero padding: '8.5', '1-9'), else None. Independent of Audible."""
    base = str((item_data or {}).get('relPath') or '').replace('\\', '/').rstrip('/').split('/')[-1]
    m = RE_FOLDER_PREFIX.match(title or '')
    if not m or not base.startswith(m.group(0)): return None
    rest = title[m.end():].strip()
    if len(rest) < 2 or not re.search(r'[^\W\d_]', rest): return None
    return rest, '-'.join(strip_lead0(x) for x in m.group(1).split('-'))

def folder_own_number(item_data):
    """F414 / F415: the single number of the book folder ('12 - Konosuba {..}' -> '12', '0.5 - Fractal Noise' -> '0.5'); a range or a
    4-digit number ('1636 - ...') is none."""
    base = str((item_data or {}).get('relPath') or '').replace('\\', '/').rstrip('/').split('/')[-1]
    m = re.match(r'^(?:book\s*)?(\d{1,3}(?:\.\d+)?)\s+-\s+\S', base, re.I)
    return strip_lead0(m.group(1)) if m else None

# code loop 2026-12-01 (F159): a number CHAIN is no volume range - '11-22-63' (Stephen King) counted as a box set (its Hardcover / Audible
# matches had to be box sets too)
BOXSET_RE = re.compile(r"(?<!\d[-–])\b\d+\s*[-–]\s*\d+\b(?!\s*[-–]\s*\d)|\b(trilog(y|ie)|box\s*set|boxed set|omnibus|sammelband|gesamtausgabe|publisher.?s pack|complete (series|collection)|collection)\b|\bbooks?\s+\d+\s*(?:-|–|&|and|,)\s*\d+", re.I)
def is_boxset_title(t):
    if not t: return False
    if re.search(r'\S\s+/\s+\S.*\S\s+/\s+\S', t): return True  # 'Dämonenblut / Nachtfeuer / Perlmond'
    hits = [m.group(0).lower() for m in BOXSET_RE.finditer(t)]
    if hits and all(h.startswith('trilog') for h in hits) \
            and re.search(r'(?i)\btrilog(?:y|ie)\b,?\s+(?:book|volume|vol\.|band|teil)\s+(?:\d+|one|two|three|eins|zwei|drei)\b(?!\s*[-–&,]\s*\d)', t):
        return False  # audit 2026-11-28: 'Dragonsong: Harper Hall Trilogy, Volume 1' names ONE volume of a trilogy, no box set
    return bool(hits)

def is_boxset_subtitle(t):
    """A subtitle naming a range of volumes with a collection word ('Die Chroniken von Waldsee Trilogie 1-3') - not 'X Trilogy, Book 3'."""
    return bool(t and re.search(r'(?i)\b(?:trilog\w*|box|omnibus|gesamtausgabe|sammelband|collection|books)\b.*\b\d+\s*[-–]\s*\d+\b', t))

ASIN_OWNERS = {}  # asin -> set of item keys (ABS library + ASINs planned in this run); an ASIN is never given to a second book
ISBN_OWNERS = {}  # isbn -> set of item keys (an ISBN is never given to a second book)
AUTHOR_LANG = {}  # (library, first author key) -> Counter of book languages (F390)


def author_language(lib_id, authors):
    """F390 (round 29): the language of a book WITHOUT one (no file tags: folder data only) for the ASIN search - the language of at least
    2 other books of its first author in the library, when at least 90 % of them agree (a German Bernhard Hennen book was searched on
    .com / .co.uk only). None when unclear."""
    c = AUTHOR_LANG.get((lib_id, name_key(authors[0]))) if authors else None
    if not c: return None
    l_, n_ = c.most_common(1)[0]
    return l_ if n_ >= 2 and n_ >= 0.9 * sum(c.values()) else None
def author_language_sure(lib_id, authors):
    """F436 (user decision 2026-12-03): the language WRITTEN to a book that has none and gets none from Audible (no ASIN / other edition) -
    at least 3 other books of its first author in the library, all in one language (F390's 2 books / 90 % stay for the search only)."""
    c = AUTHOR_LANG.get((lib_id, name_key(authors[0]))) if authors else None
    if not c or len([l_ for l_, n_ in c.items() if n_ > 0]) != 1: return None
    l_, n_ = c.most_common(1)[0]
    return l_ if n_ >= 3 else None
TITLE_OWNERS = {}  # (lib, normalized title) -> item keys: a title held by several books says nothing about WHICH volume it is
KEY_LANG = {}  # item key -> book language (who of two books sharing an ISBN holds the one of its own language)
KEY_ASIN = {}  # item key -> ABS ASIN (an ISBN shared by two books with different ASINs is wrong on at least one)
KEY_DUR = {}  # item key -> ABS duration (s): tells a duplicate (owner = same recording) from an owner with a wrong ASIN

def aud_part(q):
    """Audible series sequence -> number. '1, The Stolen Heir' (The Folk of the Air) is the position inside a sub-series, not this
    series' number (it gave The Stolen Heir 'Folk of the Air #1' next to The Cruel Prince #1, 2026-11-08): no number."""
    return None if re.match(r'\s*\d+(?:\.\d+)?\s*,\s*[^\d\s]', str(q or '')) else q

def _seq_num(v):
    m = re.search(r"\d+(?:\.\d+)?", str(v or ""))
    return float(m.group(0)) if m else None

def _series_pairs(series):
    from abs_series import series_key
    out = []
    for s in series or []:
        k = series_key(s.get("name") or s.get("title") or "")
        if k: out.append((k, _seq_num(s.get("sequence") if s.get("sequence") not in (None, "") else s.get("part"))))
    return out

def _novella_range(v):
    """'0.1 - 0.5' (Audible: The Assassin's Blade = Throne of Glass novellas 0.1-0.5) -> (0.1, 0.5). Only ranges spanning less than
    one volume: a box set '1-3' is several books and stays a different number."""
    m = re.fullmatch(r"\s*(\d+(?:\.\d+)?)\s*[-\u2013]\s*(\d+(?:\.\d+)?)\s*", str(v or ""))
    return (float(m.group(1)), float(m.group(2))) if m and 0 < float(m.group(2)) - float(m.group(1)) < 1 else None

def part_scheme_number(abs_title, cand_title, cand_series):
    """Audible counts 'Part 1, Volume 3' as #1.3 while ABS counts volumes (#3): no conflict when both titles are IDENTICAL and name
    the part and volume that Audible's number encodes (the title identifies the volume; Ascendance of a Bookworm, 2026-11-08)."""
    na, nc = normalize_title_text(abs_title or ''), normalize_title_text(cand_title or '')
    if not nc or not (na == nc or na.startswith(nc + ' ')): return False  # ABS may append the subtitle ('...: Ascendance of a Bookworm, Book 3')
    rx = r'\bpart\s+(\d+)\W+(?:volume|vol\.?|book)\s+(\d+)\b'
    m, ma = re.search(rx, cand_title or '', re.I), re.search(rx, abs_title or '', re.I)
    if not m or not ma or (int(m.group(1)), int(m.group(2))) != (int(ma.group(1)), int(ma.group(2))): return False
    want = f"{int(m.group(1))}.{int(m.group(2))}"
    return any(str((x.get('sequence') if x.get('sequence') not in (None, '') else x.get('part')) or '').strip() == want for x in cand_series or [])

def series_seq_conflict(abs_series, cand_series):
    """True if ABS and a candidate both state a number for the same series and the numbers differ (-> other volume).
    An ABS number inside a candidate's novella range ('0.1 - 0.5' vs 0.5) is no conflict."""
    rng = {}
    for s in cand_series or []:
        if r_ := _novella_range(s.get("sequence") if s.get("sequence") not in (None, "") else s.get("part")):
            from abs_series import series_key
            rng[series_key(s.get("name") or s.get("title") or "")] = r_
    for ak, an in _series_pairs(abs_series):
        if an is None: continue
        hits = [(ck, cn) for ck, cn in _series_pairs(cand_series) if cn is not None and (ak == ck or difflib.SequenceMatcher(None, ak, ck).ratio() >= 0.9)]
        # one agreeing entry is enough: Audible lists 'Dune' #1 AND 'The Dune Sequence' #12 (both key 'dune') for the same book
        if any(cn == an or (ck in rng and rng[ck][0] <= an <= rng[ck][1]) for ck, cn in hits): continue
        if hits: return True
    return False

_SERIES_SEQ, _ASIN_TITLE = {}, {}  # (host, series asin) -> [(child asin, sequence)]; (host, asin) -> title (cached per run)

_MEMBERS_CACHE = {}

def _members_file_cache():
    """series_members.json, read once per run (written by the missing-volumes report)."""
    if 'd' not in _MEMBERS_CACHE:
        try: _MEMBERS_CACHE['d'] = rw_json(SERIES_MEMBERS_FILE) or {}
        except Exception: _MEMBERS_CACHE['d'] = {}
    return _MEMBERS_CACHE['d']

def _series_members(host, series_asin):
    """Children of an Audible series with their numbers and titles (2 requests per series, cached)."""
    if (host, series_asin) not in _SERIES_SEQ:
        # speed 2026-11-15: the missing-volumes report keeps every series list (series_members.json, fresh for SERIES_LIST_DAYS) - used
        # here too instead of 2 requests per series in every run
        c_ = _members_file_cache().get(f"v2|{host}|{series_asin}")
        try: fresh_ = c_ and datetime.now(timezone.utc) - datetime.fromisoformat(c_['ts']) < timedelta(days=SERIES_LIST_DAYS) and c_.get('members')
        except (KeyError, ValueError, TypeError): fresh_ = False
        if fresh_:
            _SERIES_SEQ[(host, series_asin)] = [(m['asin'], str(m.get('num') or '').strip()) for m in c_['members'] if m.get('asin')]
            with IO_LOCK:
                for m in c_['members']:
                    if m.get('asin') and m.get('title'): _ASIN_TITLE.setdefault((host, m['asin']), m['title'])
    if (host, series_asin) not in _SERIES_SEQ:
        hdr = {"User-Agent": FIXED_USER_AGENT, "Accept": "application/json"}
        throttle('audible_api', host)
        try:
            r = requests.get(f"https://{host}/1.0/catalog/products/{series_asin}", params={"response_groups": "relationships"}, headers=hdr, timeout=15)
            rel = ((r.json().get('product') or {}).get('relationships') or []) if r.status_code == 200 else None
        except (requests.RequestException, ValueError): rel = None
        if rel is None: return None  # unknown: never used as proof
        kids = [(x['asin'], str(x.get('sequence') or '').strip()) for x in rel if x.get('relationship_to_product') == 'child' and x.get('asin')]
        need = [a for a, _ in kids if (host, a) not in _ASIN_TITLE]
        for i in range(0, len(need), 50):
            throttle('audible_api', host)
            try:
                r = requests.get(f"https://{host}/1.0/catalog/products", params={"asins": ",".join(need[i:i + 50]), "response_groups": "product_desc"},
                                 headers=hdr, timeout=20)
                prods = (r.json().get('products') or []) if r.status_code == 200 else None
            except (requests.RequestException, ValueError): prods = None
            if prods is None: return None
            for p in prods: _ASIN_TITLE[(host, p.get('asin'))] = p.get('title') or ''
        _SERIES_SEQ[(host, series_asin)] = kids
    return [(a, q, _ASIN_TITLE.get((host, a), '')) for a, q in _SERIES_SEQ[(host, series_asin)]]

def abs_number_disproved(abs_series, cand, cand_title, cand_series, host):
    """ABS states another number for this series than Audible does. The ABS number is PROVABLY wrong (user wish 2026-11-08) only if
    Audible's own series list has no OTHER volume with this title (The Hunter's Code 1 and 2 share title and narrator) and the ABS
    number belongs to another title there or does not exist in that series. Returns {series key: Audible number} or None.
    The caller additionally requires the same recording (identical title, runtime ±2 min, a shared narrator)."""
    fixes = {}
    nt = normalize_title_text(cand_title)
    for ak, an in _series_pairs(abs_series):
        for s in cand_series or []:
            ck, cn = (_series_pairs([s]) or [(None, None)])[0]
            if an is None or cn is None or an == cn or not (ak == ck or difflib.SequenceMatcher(None, ak, ck).ratio() >= 0.9): continue
            if not s.get('asin'): return None
            members = _series_members(host, s['asin'])
            if not members: return None
            num = lambda q: float(q) if re.fullmatch(r'\d+(\.\d+)?', str(q or '').strip()) else None
            # another VOLUME with this title (other number: The Hunter's Code 1/2) -> no proof; the same number = another edition, fine
            if any(a != cand and normalize_title_text(t) == nt and num(q) != cn for a, q, t in members): return None
            at_abs = [t for a, q, t in members if num(q) == an]
            if any(normalize_title_text(t) == nt for t in at_abs): return None
            # F415 (shadow test 2026-12-03): '0.5 - Fractal Noise' - the ABS number IS the book folder's own number (the user's reading
            # order, Audible counts publication order #2): the book is proven, its number is not wrong -> None = keep the ABS number
            fn_ = SEARCH_CTX.get('folder_num')
            fixes[ck] = None if fn_ is not None and num(fn_) == an else (s.get('part') or s.get('sequence'))
    return fixes or None

def own_volume_conflict(title, cand_title, abs_series, cand_series=None, folder_num=None):
    """F414 (shadow test 2026-12-03, '12 - Konosuba' got Vol. 1, '05 - Apocalypse Bringer Mynoghra' Vol. 8): a title WITHOUT a number
    that is only the series name ('Konosuba', folder-only import) says nothing about the volume - the book folder's number / the ABS
    series numbers are the book's numbers when the candidate's title starts with the ABS title and the ABS title is a series name of
    the book / the candidate (or a word-prefix of one, >= 8 letters). A candidate TITLE naming another volume ('..., Vol. 1') is then
    another book. A real title stays free ('Sea of Swords' = '...: Paths of Darkness, Book 3' on Drizzt #13, 'Brigands & Breadknives'
    in the own reading order - library check). Returns (candidate numbers, own numbers) or None. Audible's 'Part P, Volume V' = #P.V
    is no conflict (Ascendance of a Bookworm)."""
    if extract_volume(title): return None
    c_v = extract_volume(cand_title)
    if not c_v: return None
    from abs_series import series_key
    nq = lambda q: (lambda f: str(int(f)) if f == int(f) else str(f))(float(q))
    own = {nq(folder_num)} if folder_num and re.fullmatch(r'\d+(?:\.\d+)?', str(folder_num)) else set()
    own |= {nq(s.get('sequence')) for s in abs_series or [] if re.fullmatch(r'\d+(?:\.\d+)?', str(s.get('sequence') or '').strip())}
    if not own: return None
    na, nc, tk = normalize_title_text(title), normalize_title_text(cand_title), series_key(title or '')
    keys = {series_key(s.get('name') or s.get('title') or '') for s in list(abs_series or []) + list(cand_series or [])} - {''}
    if not (na and nc.startswith(na + ' ') and len(tk) >= 3 and any(tk == k or (len(tk) >= 8 and k.startswith(tk + ' ')) for k in keys)): return None
    if (m := re.search(r'(?i)\bpart\s+(\d+)\W+(?:volume|vol\.?|book)\s+(\d+)\b', cand_title or '')) and nq(f"{m.group(1)}.{m.group(2)}") in own: return None
    c_n = {nq(x) for x in c_v if re.fullmatch(r'\d+(?:\.\d+)?', x)}
    return (c_n, own) if c_n and not c_n & own else None

def series_number_hit(abs_series, cand_series):
    """ABS and the candidate list the same series (name equal after normalisation) with the SAME number."""
    return any(an is not None and cn is not None and an == cn and (ak == ck or difflib.SequenceMatcher(None, ak, ck).ratio() >= 0.9)
               for ak, an in _series_pairs(abs_series) for ck, cn in _series_pairs(cand_series))


def series_seq_unconfirmed(abs_series, cand_series):
    """True if ABS says 'volume 2 or higher' of a series but the candidate shows no matching number
    (e.g. ABS 'Hell Mode #3' vs Audible 'Hell Mode' without number -> probably volume 1)."""
    cands = _series_pairs(cand_series)
    for ak, an in _series_pairs(abs_series):
        if an is None or an <= 1: continue
        if not any(cn == an and (ak == ck or difflib.SequenceMatcher(None, ak, ck).ratio() >= 0.9) for ck, cn in cands): return True
    return False

class RateLimitException(Exception):
    def __init__(self, msg, is_hard=False): super().__init__(msg); self.is_hard = is_hard

HC_ISBN_FAILED = set()  # F490: ASINs whose print-ISBN query failed in this run


class SourceBlockedException(Exception):
    """A non-critical source (Goodreads) blocks us. Skip the source instead of aborting the run."""

# ================= UTILS =================

_last_request = {}
def throttle(source, host=None):
    """Wait until MIN_INTERVAL[source] seconds have passed since the last request to that source (with host: to that host -
    the Audible marketplaces are separate servers, so .com and .de do not slow each other down)."""
    if recorder.REPLAY_DIR: return  # replay: nothing goes out
    if recorder.RECORD_DIR and not (source == 'goodreads' and GR_IMPERSONATE): return  # recorder.py waits before LIVE requests;
    # impersonated Goodreads requests bypass the recorder, so they must be spaced here (2026-11-08: a test burst of 12 pages in 30 s)
    tkey = f"{source}:{host}" if host else source
    with _THROTTLE_LOCKS.setdefault(tkey, threading.Lock()):  # parallel books: the spacing holds across all threads
        wait = MIN_INTERVAL.get(source, 0) - (time.monotonic() - _last_request.get(tkey, 0))
        # improvement 2026-12-02 (I14, user OK): no random extra wait for Hardcover (a login API: the jitter only cost 0.25 s per request,
        # ~12 min of a full run; 1.1-1.2 s apart stays below its 60/min limit, the 'remaining <= 3' pause stays)
        jit_ = 0.0 if source == 'hardcover' else random.uniform(0, MIN_INTERVAL[source] * 0.4 if source == 'goodreads' else min(0.5, MIN_INTERVAL.get(source, 0) / 2))
        if wait > 0: time.sleep(wait + jit_)
        _last_request[tkey] = time.monotonic()

GR_BASE_INTERVAL = MIN_INTERVAL['goodreads']
def gr_autothrottle(r):
    """AutoThrottle (idea from Scrapling): a slow Goodreads answer (server under load or starting to rate-limit) widens
    the interval x1.5 (max 6x the setting), fast answers narrow it back slowly; never below GOODREADS_INTERVAL."""
    el = r.elapsed.total_seconds() if hasattr(r.elapsed, 'total_seconds') else float(r.elapsed or 0)  # curl_cffi: float seconds
    cur = MIN_INTERVAL['goodreads']
    new = min(cur * 1.5, GR_BASE_INTERVAL * 6) if el > 3 else max(GR_BASE_INTERVAL, cur * 0.9)
    if abs(new - cur) >= 1 or (new == GR_BASE_INTERVAL and cur != new):
        logging.info(f"        🐢 Goodreads answered in {el:.1f}s -> interval {cur:.0f}s -> {new:.0f}s")
    MIN_INTERVAL['goodreads'] = new

def retry_after_seconds(r):
    """Retry-After header (seconds or HTTP date) -> seconds, else None."""
    v = (r.headers.get('Retry-After') or '').strip()
    if not v: return None
    if v.isdigit(): return int(v)
    try:
        from email.utils import parsedate_to_datetime
        return max(0, int((parsedate_to_datetime(v) - datetime.now(timezone.utc)).total_seconds()))
    except Exception:
        return None

def book_lang_allowed(l):
    """BOOK_LANGUAGES (user 2026-11-09: 'only German and English books, everything else is an error'): empty = every language."""
    return not BOOK_LANGUAGES or map_language(l) in BOOK_LANGUAGES

def map_language(raw):
    if not raw: return None
    raw = str(raw).strip()
    k = raw.lower().replace('_', '-')
    # code loop 2026-11-30 (F100): 'und' / 'mul' / 'zxx' (ISO: undetermined, several, no language) are no language ('Und' was compared
    # with Audible's); 'en_GB' / 'English (US)' / 'pt-BR': the region goes when the base is known
    if k in ('und', 'mul', 'zxx', 'mis', 'unknown', 'n/a'): return None
    if k in LANGUAGE_MAP: return LANGUAGE_MAP[k]
    base = re.sub(r'\s*\(.*\)\s*$', '', k).split('-')[0].strip()
    if base in LANGUAGE_MAP: return LANGUAGE_MAP[base]
    return raw[:1].upper() + raw[1:]

def setup_logging():
    os.makedirs(LOG_DIR, exist_ok=True)
    f = os.path.join(LOG_DIR, f"run_{RUN_ID}.log" if os.getenv('RUN_ID') else f"run_{datetime.now().strftime('%Y-%m-%d_%H-%M-%S')}.log")
    logging.basicConfig(level=getattr(logging, LOG_LEVEL, logging.INFO), format='%(asctime)s - %(levelname)s - %(message)s',
                        handlers=[logging.FileHandler(f, encoding='utf-8'), logging.StreamHandler()])
    global LOG_ROUTER
    root = logging.getLogger()
    LOG_ROUTER = _BookLogRouter(list(root.handlers))
    root.handlers = [LOG_ROUTER]
    logging.getLogger("urllib3").setLevel(logging.WARNING)
    return f



# ================= CHANGE JOURNAL =================

def _plain(v):
    """Make ABS values journal-friendly (series/authors lose their internal ids)."""
    if isinstance(v, list):
        return [({k: x.get(k) for k in ('name', 'sequence') if k in x} if ('name' in x or 'sequence' in x) else dict(x)) if isinstance(x, dict) else x for x in v]  # chapters keep start/end/title
    return v

def journal_change(iid, key, title, field, old, new, source, extra=None):
    """Append one change to changes.jsonl (or the planned-changes file in DRY_RUN)."""
    entry = {'run': RUN_ID, 'ts': datetime.now(timezone.utc).isoformat(timespec='seconds'), 'item': iid, 'key': key,
             'title': title, 'field': field, 'old': _plain(old), 'new': _plain(new), 'source': source, 'dry_run': DRY_RUN}
    if extra: entry.update(extra)
    path = PLANNED_FILE if DRY_RUN else CHANGES_FILE
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        append_jsonl(path, entry, IO_LOCK)  # F542 (round 77) fresh line after a torn one; F543 (round 78): one helper for every appender
    except OSError as e: logging.error(f"Journal write failed: {e}")

def listing_value(field, v):
    """A metadata value in the form of the ABS library listing (one request per run compares against it)."""
    if v is None: return ''
    if isinstance(v, str): pass  # already the listing form ('A #1, B #2' / 'Name, Name'); iterating it gave '' for series (2026-11-08)
    elif field in ('authors', 'narrators'):
        v = ', '.join((x.get('name') if isinstance(x, dict) else str(x)) for x in (v or []) if x)
    elif field == 'genres' and isinstance(v, (list, tuple)):
        # code loop 2026-12-01 (F164): genres compared as str(list) - undone genres in ANOTHER ORDER were written again (undo rule);
        # only the undo rule uses genres here (no watch field)
        v = ', '.join(sorted(str(x).strip().lower() for x in v if x))
    elif field == 'series':
        v = ', '.join(f"{x.get('name')} #{x.get('sequence')}" if x.get('sequence') not in (None, '') else str(x.get('name')) for x in (v or []) if isinstance(x, dict) and x.get('name'))
    return re.sub(r'\s+', ' ', str(v)).strip().lower()

def listing_field(item, field):
    md = (item.get('media') or {}).get('metadata') or {}
    return {'authors': md.get('authorName'), 'narrators': md.get('narratorName'), 'series': md.get('seriesName')}.get(field, md.get(field))

def abs_update(iid, key, title, updates, old_meta, source, tags=None, old_tags=None, extra=None, written=None):
    # written: optional dict - filled with the fields really written (after the undo filters) (F201)
    """The only way this script writes metadata/tags to ABS. Journals every field (old -> new).
    In DRY_RUN nothing is sent, the change is only written to the planned-changes file."""
    # User decision 2026-11-08: only lock_<field> tags protect a field. A value changed in ABS (by you or by an ABS rescan -
    # ABS cannot tell them apart) is checked again and corrected like any other value.
    if not updates and tags is None: return True
    if isinstance(updates.get('narrators'), list) and updates['narrators'] and not str(source).startswith(('applied:', 'review', 'manual', 'book_page')):  # F372: your own values stay
        # F370 (parallel review round 21): placeholders are 'Full Cast' (library convention) - and no placeholder next to real names
        # ('Various' replaced 'Full Cast' on Waking Gods, 'Dominic Hoffman, Various' on The Starless Sea)
        # ('Full Cast' itself stays - also next to names, Audible's own credit; only 'Various' & co. go)
        nk_ = lambda n: name_key(n) in NARR_PLACEHOLDERS and name_key(n) not in ('fullcast', 'afullcast', 'thefullcastfamily')
        real_ = [n for n in updates['narrators'] if n and not nk_(n)]
        cast_ = any(name_key(n) in ('various', 'variousnarrators', 'multiplenarrators', 'variousreaders') for n in updates['narrators'] if n)
        # F372: 'Full Cast' only for a CAST placeholder ('Various'); 'Library of Congress recording' / 'Unknown' alone = nothing to write
        if real_ or cast_: updates = dict(updates, narrators=real_ or ['Full Cast'])
        else: updates = {k_: v_ for k_, v_ in updates.items() if k_ != 'narrators'}
        if 'narrators' in updates and updates['narrators'] == list((old_meta or {}).get('narrators') or []): updates.pop('narrators')
        if not updates and tags is None: return True
    if updates and key and not str(source).startswith(('applied:', 'review', 'manual', 'series_page', 'book_page')):
        # a change YOU undid (history / undo) is your decision: the script never writes the same value again (2026-11-09) - unless you apply it yourself
        journal_last(key, 'asin')
        for f_ in [f_ for f_, v_ in updates.items() if listing_value(f_, v_) in _UNDONE_VAL.get((key, f_), ())]:
            logging.info(f"        ↩️ {f_}: '{listing_value(f_, updates[f_])}' was undone by you before - not written again (lock_{f_} to keep it for good)")
            updates = {k_: v_ for k_, v_ in updates.items() if k_ != f_}
        if not updates and tags is None:
            if written is not None: written['_undone'] = True  # F258: refused by the undo rule (not an ABS error)
            return False
    if tags is not None and key and not str(source).startswith(('applied:', 'review', 'manual', 'series_page', 'book_page')):
        # code loop 2026-12-01 (F163): the rule above skipped tags - theme tags YOU undid came back with the next scan
        journal_last(key, 'asin')
        gone_ = _UNDONE_TAGS.get(key) or set()
        had_ = {str(t).lower() for t in (old_tags or [])}
        if gone_ and (drop_ := [t for t in tags if str(t).lower() in gone_ and str(t).lower() not in had_
                                and not re.fullmatch(r'(?:audible|hardcover) \d\.\d\+', str(t).lower())]):  # F351: rating tags follow the rating
            logging.info(f"        ↩️ tags {drop_} were undone by you before - not added again")
            tags = [t for t in tags if t not in drop_]
            if sorted(map(str, tags)) == sorted(map(str, old_tags or [])): tags = None
        if not updates and tags is None: return False
    if not DRY_RUN:
        payload = {}
        if updates: payload['metadata'] = updates
        if tags is not None: payload['tags'] = tags
        relinked_ = None  # F402: the old author list, when the first author was linked alone before the write
        if isinstance((updates or {}).get('authors'), list) and updates['authors']:
            # F402 (round 33 review): ABS keeps surviving author links in their order and appends added names - a new / renamed FIRST
            # author ended behind the old co-author ('Plum Parrot' stayed before 'MC Gallup'), journaled in the wanted order. First
            # author alone first, then the whole list (abs_author_order's two steps)
            _nm = lambda v: [str((x.get('name') if isinstance(x, dict) else x) or '') for x in (v or [])]
            on_, nn_ = _nm((old_meta or {}).get('authors')), _nm(updates['authors'])
            if on_ and on_ != nn_ and abs_link_order(on_, nn_) != nn_:
                f0_ = updates['authors'][0] if isinstance(updates['authors'][0], dict) else {'name': updates['authors'][0]}
                try:
                    if abs_session.patch(f"{ABS_URL}/api/items/{iid}/media", json={'metadata': {'authors': [f0_]}}, timeout=30).status_code == 200:
                        relinked_ = [{'name': n} for n in on_]
                except requests.exceptions.RequestException: relinked_ = [{'name': n} for n in on_]  # may have been taken: restore on failure

        def _restore_authors():  # F402: never leave the book with only the first author
            if relinked_ is None: return
            for i_ in range(3):
                try:
                    if abs_session.patch(f"{ABS_URL}/api/items/{iid}/media", json={'metadata': {'authors': relinked_}}, timeout=30).status_code == 200: return
                except requests.exceptions.RequestException: pass
                time.sleep(2 * (i_ + 1))
            logging.error(f"        ❌ '{title}': the old authors could not be linked again - check the book in ABS")
        try: r = abs_session.patch(f"{ABS_URL}/api/items/{iid}/media", json=payload)
        except requests.exceptions.RequestException:
            # F246 (parallel review round 3): a timeout AFTER ABS took the write left a change without journal (no undo). Read back once
            try:
                med_ = (abs_session.get(f"{ABS_URL}/api/items/{iid}", timeout=30).json().get('media') or {})
                md_ = med_.get('metadata') or {}
                took_ = all((normalize_desc(md_.get(f_)) == normalize_desc(v_)) if f_ == 'description' else (listing_value(f_, md_.get(f_)) == listing_value(f_, v_))  # F482: ABS stores '&amp;' / '<br />'
                            for f_, v_ in (updates or {}).items() if f_ in md_)
                if tags is not None:  # F524 (round 63): a tags write that ABS took is journaled too
                    took_ = took_ and sorted(str(t).lower() for t in (med_.get('tags') or [])) == sorted(str(t).lower() for t in tags)
            except Exception: took_ = False
            if not took_:
                if not took_: _restore_authors()
                raise
            logging.info("        ℹ️ ABS answered late but has the new values: journaled")
            r = type('R', (), {'status_code': 200, 'text': ''})()
        if r.status_code != 200:
            logging.error(f"        ❌ ABS update failed for '{title}' (HTTP {r.status_code}): {r.text[:200]}")
            _restore_authors()
            return False
    for field, new in (updates or {}).items():
        journal_change(iid, key, title, field, (old_meta or {}).get(field), new, source, extra)
        if field in WATCH_FIELDS and not DRY_RUN:
            with IO_LOCK: LAST_WRITTEN.setdefault(key, {})[field] = {'ours': listing_value(field, new), 'old': listing_value(field, (old_meta or {}).get(field))}
    if tags is not None: journal_change(iid, key, title, 'tags', old_tags, tags, source, extra)
    if not DRY_RUN and key:
        with IO_LOCK: OUR_WRITTEN.add(key)
    if written is not None: written.update(updates or {})
    return True

def wait_for_abs_scan(where, max_wait=900):
    """Check of the run 2026-11-15: the ABS library scan (cron every 30 min) ran WHILE the script wrote - it had read a book's files
    before our write and saved its own result after it, so cleared subtitles came back from the audio tags (41 books, every run).
    Before writing, the script waits until no ABS scan task is running (at most max_wait seconds)."""
    if DRY_RUN: return
    t0 = time.monotonic(); said = False
    while time.monotonic() - t0 < max_wait:
        try: tasks = (abs_session.get(f"{ABS_URL}/api/tasks", timeout=15).json() or {}).get('tasks') or []
        except Exception: return
        busy = [t for t in tasks if 'scan' in str(t.get('action') or '').lower() and not t.get('isFinished')]
        if not busy: break
        if not said: logging.info(f"   ⏳ ABS is scanning a library - waiting before {where} (writes during a scan can be overwritten)"); said = True
        time.sleep(10)
    if said: logging.info(f"   ABS scan finished after {time.monotonic() - t0:.0f}s")

_SCAN_GATE = {'t': 0.0}
_SCAN_GATE_LOCK = threading.Lock()

def scan_gate():
    """At most every 30 s: is an ABS scan running? Then wait for it - the other workers wait at the lock meanwhile, so no book is
    written during the scan."""
    if DRY_RUN: return
    with _SCAN_GATE_LOCK:
        if time.monotonic() - _SCAN_GATE['t'] < 30: return
        wait_for_abs_scan('the next books')
        _SCAN_GATE['t'] = time.monotonic()

OUR_WRITTEN = set()  # keys this run wrote to
SECOND_PASS = []  # books whose ASIN came from Hardcover in this run: processed once more after the book step
LISTING_FAILED = set()  # F151: libraries whose listing could not be loaded in this run (library-wide reports are not written)

EMBED_JOBS = {}  # key -> {'clear_subtitle': True} (file-tag subtitle cleared for the embed) / {'kept_subtitle': True} (kept: no embed this run) (IO_LOCK)

def embed_on():
    """Embedding is possible in THIS run: switch on, a quick-mode run (new books), a real run, no record / replay test."""
    return EMBED_NEW_BOOKS and QUICK_RUN and not DRY_RUN and not (recorder.RECORD_DIR or recorder.REPLAY_DIR)

def embed_why_not(key, item, asin=None):
    """None = the book can be embedded now (EN.why_not; asin = this run's ASIN when ABS has none yet), else (reason, final)."""
    md_ = ((item or {}).get('media') or {}).get('metadata') or {}
    if asin and not EN.item_asin(item): item = dict(item or {}, media=dict((item or {}).get('media') or {}, metadata=dict(md_, asin=asin)))
    with IO_LOCK:
        queue_ = rw_json(REVIEW_FILE, track=False) or []
        dec_ = rw_json(os.path.join(SCRIPT_DIR, 'review_decisions.json'), track=False) or {}  # F546 (round 84): your decisions (open_blocks)
        mrv_ = rw_json(EN.merge_review_file(SCRIPT_DIR), track=False) or {}  # F549 (round 86): the series task's review list
        mdec_ = rw_json(EN.merge_decisions_file(SCRIPT_DIR), track=False) or {}
    # F503 (round 51): the file differs from its chapter fingerprint (the chain swapped it) - the chapter check runs first, else
    # forceEmbedChapters writes ABS's OLD chapter times into the new file
    fp_old_ = (EN.load(EN.chapter_files_path(SCRIPT_DIR)) or {}).get(key)
    if key in (EN.load(EN.embedded_file(SCRIPT_DIR)) or {}): return ('already embedded', True)  # (before the print check: no log noise)
    # F548 (round 85): a change you saved for this book waits for its run, or your override changed after this run loaded it
    if key in EN.pending_keys(SCRIPT_DIR): return ('a change you saved waits for its run', False)
    try:
        with open(OVERRIDES_FILE, encoding='utf-8') as f_: ov_now_ = (json.load(f_) or {}).get(key)
    except (OSError, ValueError): ov_now_ = OVERRIDES.get(key)
    if (ov_now_ or {}) != (OVERRIDES.get(key) or {}): return ('your book-page change waits for its run', False)
    if fp_old_ and EN.file_print(item) and fp_old_ != EN.file_print(item): return ('the audio file changed: chapter check first', False)
    return EN.why_not(key, item, EN.load(EN.embedded_file(SCRIPT_DIR)), EN.load(EN.tries_file(SCRIPT_DIR)), queue_, decisions=dec_, journal=CHANGES_FILE,
                     merge_review=mrv_, merge_decisions=mdec_)

def embed_clears_subtitle(key, item, asin):
    """file_tag_subtitle guard (user decision 2026-12-06: never embed a wrong value ABS holds). When this book is embedded at the end of
    the run, the subtitle abs_ratings wants cleared is cleared (journaled by the normal write) instead of kept; otherwise (switch off, test
    run, not a quick run, book not eligible) the old guard keeps it."""
    if not embed_on() or embed_why_not(key, item, asin) is not None: return False
    with IO_LOCK: EMBED_JOBS.setdefault(key, {})['clear_subtitle'] = True
    return True

def embed_new_books():
    """End of a quick-mode run: ABS embeds the checked metadata into the audio files of this run's new books that are ready (< 24 h in
    ABS = still on the cache, ASIN set, no open title/series/author/ASIN review entry, not embedded before, no m4b catch-up, no ABS task
    running). One book at a time; a book that has to wait is started again by the web UI's quick mode (webui/core.py quick_poll)."""
    if not embed_on(): return
    keys = [k for k in ONLY_ITEMS if (RESULTS.get(k) or {}).get('run') == RUN_ID and (RESULTS.get(k) or {}).get('status') != 'error']
    if not keys: return
    lk_ = EN.lock_state()
    if lk_ == 'present': logging.info("   🏷️ Metadata not embedded: the m4b catch-up is running (lock file) - tried again at the next quick-mode poll"); return
    if lk_ == 'invisible': logging.info(f"   ℹ️ m4b catch-up lock not visible here ({EN.LOCK_FILE}) - that check is skipped")
    import chapter_audio as _CA
    for key in keys:
        iid = key.partition('_')[2]
        try: item = abs_session.get(f"{ABS_URL}/api/items/{iid}", params={'expanded': 1}, timeout=30).json()
        except Exception as e: logging.warning(f"   ⚠️ Embed: book {key} not readable ({type(e).__name__}) - tried again at the next poll"); continue
        md_ = (item.get('media') or {}).get('metadata') or {}
        title = md_.get('title') or key
        why_ = embed_why_not(key, item)
        if why_ is None and (EMBED_JOBS.get(key) or {}).get('kept_subtitle'): why_ = ('the subtitle abs_ratings found wrong was kept (audio tag)', False)
        if why_ is not None:
            if why_[0] != 'already embedded': logging.info(f"   🏷️ '{title}': metadata not embedded - {why_[0]}{'' if why_[1] else ' (tried again later)'}")
            continue
        try: tasks_ = EN.get_tasks(abs_session, ABS_URL)
        except Exception: tasks_ = None
        if tasks_ is None or EN.busy_tasks(tasks_):
            logging.info(f"   🏷️ '{title}': metadata not embedded - {'ABS is busy with a task' if tasks_ else 'ABS tasks not readable'} (tried again at the next poll)"); continue
        from abs_series import expand_locks as _xl
        clear_ = bool((EMBED_JOBS.get(key) or {}).get('clear_subtitle')) and not ({'lock_subtitle', 'lock_title'} & set(_xl(item_tags(item))))  # F492
        if clear_ and str(md_.get('subtitle') or '').strip():
            # an ABS scan since the book step put the file's subtitle tag back - cleared again, else the embed would write it into the file
            if not abs_update(iid, key, title, {'subtitle': ''}, {'subtitle': md_.get('subtitle')}, 'embed_subtitle'): continue
            logging.info(f"   🏷️ '{title}': subtitle '{md_.get('subtitle')}' cleared again (an ABS scan had restored it from the file)")
        fp_old = _CA.file_print(item)
        wait_for_abs_scan('embedding the metadata')
        if clear_:
            # F552 (round 88): a scan that ran between the clear and here put the file's subtitle back - never embed it (next poll)
            try: sub_now_ = ((abs_session.get(f"{ABS_URL}/api/items/{iid}", timeout=30).json().get('media') or {}).get('metadata') or {}).get('subtitle')
            except Exception: sub_now_ = 'unknown'
            if str(sub_now_ or '').strip():
                logging.info(f"   🏷️ '{title}': metadata not embedded - an ABS scan restored the subtitle (tried again at the next poll)"); continue
        try: done_, err = EN.embed_book(abs_session, ABS_URL, iid)
        except Exception as e: done_, err = False, f"{type(e).__name__}: {e}"
        if done_ and err: logging.warning(f"   ⚠️ '{title}': {err}")
        if not done_:
            n_ = EN.note_failure(SCRIPT_DIR, key, err)
            logging.warning(f"   ⚠️ '{title}': metadata not embedded ({err}) - try {n_}/{EN.MAX_TRIES}{', given up' if n_ >= EN.MAX_TRIES else ', tried again at the next poll'}")
            continue
        EN.mark_embedded(SCRIPT_DIR, key)
        journal_change(iid, key, title, 'file_tags', None, {'asin': md_.get('asin'), 'subtitle_cleared': clear_, 'backup': False}, 'embed')  # F634
        with IO_LOCK: OUR_WRITTEN.add(key)  # the rescan stamps the item: its fingerprint is refreshed (no 'manual update' next run)
        logging.info(f"   🏷️ '{title}': metadata embedded into the audio file")
        try:  # the embed changed the file size: new fingerprint, so quick mode does not take it for a file the chain replaced
            new_ = abs_session.get(f"{ABS_URL}/api/items/{iid}", params={'expanded': 1}, timeout=30).json()
            fp_new, files_ = _CA.file_print(new_), os.path.join(SCRIPT_DIR, 'cache', 'chapter_files.json')
            with IO_LOCK:
                cur_ = rw_json(files_) or {}
                # F633: only the same recording (length unchanged since fp_old) - a length change is a swap the chapter check must see;
                # a stored print of an earlier tag state of the same recording is replaced too (else quick mode took the embed for a swap)
                if fp_new and fp_new != fp_old and EN.same_length_print(fp_old, fp_new) \
                        and (cur_.get(key) in (None, fp_old) or EN.same_length_print(cur_.get(key), fp_new)):
                    cur_[key] = fp_new; rw_json(files_, cur_)
                elif key in cur_ and (err or fp_new == fp_old):  # F506 (round 53): ABS has not rescanned yet - no stale print, the next one is first sight
                    cur_.pop(key, None); rw_json(files_, cur_)
            if clear_ and str((((new_.get('media') or {}).get('metadata') or {}).get('subtitle')) or '').strip():
                logging.warning(f"   ⚠️ '{title}': the subtitle came back after the embed - the file still has the old tag")
        except Exception as e: logging.warning(f"   ⚠️ '{title}': state after the embed not read ({type(e).__name__})")

def refresh_own_fingerprints():
    """Check of the run 2026-11-15: 1884 'manual updates' after a run that changed genres / tags of most books - the fingerprints were
    those seen at the START of that run, before our own writes. After the run, the books we wrote get the fingerprint of their new
    state (one listing per library), so only YOUR later changes count as manual updates."""
    if DRY_RUN or not OUR_WRITTEN: return
    fp = rw_json(META_FP_FILE) or {}; n = 0
    keep_ = manual_unprocessed()  # F519: an unprocessed manual update keeps its old fingerprint (F187)
    for lib in LIBRARY_IDS:
        try: items = abs_session.get(f"{ABS_URL}/api/libraries/{lib}/items", timeout=120).json().get('results') or []
        except Exception as e:
            logging.warning(f"   Fingerprints of {lib} not refreshed: {e}"); continue
        for it in items:
            k = f"{lib}_{it['id']}"
            if k in OUR_WRITTEN and k not in keep_: fp[k] = meta_fingerprint(it); n += 1
    rw_json(META_FP_FILE, fp)
    logging.info(f"   Fingerprints refreshed for {n} book(s) written in this run (no 'manual update' next run)")

def image_ext(data):
    """File extension from the image bytes (magic numbers)."""
    if data[:3] == b'\xff\xd8\xff': return 'jpg'
    if data[:8] == b'\x89PNG\r\n\x1a\n': return 'png'
    if data[:4] == b'RIFF' and data[8:12] == b'WEBP': return 'webp'
    return 'jpg'

def abs_set_cover(iid, key, title, url, source, replace=False, fallback=False):
    """Set a cover from URL. replace=True: ABS already has a cover -> it is backed up first (cover_backup/<item>_<run>.img) and the
    journal's 'old' holds the backup path, so undo uploads it again. Without a backup nothing is replaced. Undo of a new cover removes it."""
    old = None
    if not DRY_RUN:
        if replace:
            try:
                rb = abs_session.get(f"{ABS_URL}/api/items/{iid}/cover", params={'raw': 1}, timeout=60)
                if rb.status_code != 200 or not rb.content: raise OSError(f"HTTP {rb.status_code}")
                os.makedirs(os.path.join(SCRIPT_DIR, 'cover_backup'), exist_ok=True)
                ext = image_ext(rb.content)  # ABS accepts only png, jpg, jpeg, webp file names on upload (undo)
                old = os.path.join(SCRIPT_DIR, 'cover_backup', f"{iid}_{RUN_ID}.{ext}")
                if not os.path.exists(old):  # F399: never overwrite this run's backup (a retry after a timeout ABS still finished)
                    with open(old, 'wb') as f: f.write(rb.content)
            except Exception as e:
                logging.warning(f"        ⚠️ Old cover of '{title}' could not be backed up ({e}): cover NOT replaced")
                return False
        try:  # ABS downloads the image itself; a 2400px original can take longer than the usual 30 s (timeout 2026-11-15)
            r = abs_session.post(f"{ABS_URL}/api/items/{iid}/cover", json={"url": url}, timeout=120)
            err = None if r.status_code == 200 else f"HTTP {r.status_code}: {r.text[:200]}"
        except requests.exceptions.RequestException as e: err = str(e)[:200]
        if err:
            if fallback: logging.info(f"        ℹ️ ABS could not load the original-size cover ({err}): trying the smaller one")
            else: logging.error(f"        ❌ Cover upload failed for '{title}' ({err})")
            return False
    elif replace: old = '(existing cover, backed up on a real run)'
    journal_change(iid, key, title, 'cover', old, url, source)
    with IO_LOCK: COVERS_SET.add(iid)
    return True

COVERS_SET = set()  # items that got a cover from a URL in this run (ABS keeps it in /metadata already)
COVERS_TO_METADATA = os.getenv('COVERS_TO_METADATA', 'true').lower() == 'true'  # web UI switch (user 2026-11-19)
COVER_EXTS = ('jpg', 'jpeg', 'png', 'webp')  # ABS accepts only these file names on upload

def cover_to_metadata(iid, key, title, cover_path):
    """Spin-up chat 2026-11-19: a cover ABS took from the book folder (coverPath /data/...) is read from that folder whenever an app asks for
    a size not yet in /metadata/cache/covers - that wakes the array disk. The same bytes are uploaded as a file, so ABS keeps its own copy in
    /metadata/items/<id>/ (storeCoverWithItem off) and points coverPath there. The original in the book folder is never touched.
    Undo sets coverPath back to the folder file (journal 'old', cover_move)."""
    if not cover_path or str(cover_path).startswith('/metadata/') or iid in COVERS_SET: return False
    if DRY_RUN:
        logging.info(f"        🖼️ Cover would be copied from the book folder to ABS metadata (DRY_RUN): {cover_path}")
        journal_change(iid, key, title, 'cover', cover_path, f'/metadata/items/{iid}/', 'cover_to_metadata', {'cover_move': True})
        return True
    try:
        rb = abs_session.get(f"{ABS_URL}/api/items/{iid}/cover", params={'raw': 1}, timeout=60)
        if rb.status_code != 200 or not rb.content: raise OSError(f"HTTP {rb.status_code}")
        ext = os.path.splitext(str(cover_path))[1].lower().lstrip('.')
        if ext not in COVER_EXTS: ext = image_ext(rb.content)
        mime = 'image/png' if ext == 'png' else 'image/webp' if ext == 'webp' else 'image/jpeg'
        # the session sends Content-Type: application/json - None drops it, so requests writes the multipart header with its boundary
        r = abs_session.post(f"{ABS_URL}/api/items/{iid}/cover", files={'cover': (f"cover.{ext}", rb.content, mime)}, headers={'Content-Type': None}, timeout=120)
        res = r.json() if r.status_code == 200 else {}
        new = str(res.get('cover') or '')
        if not res.get('success') or not new.startswith('/metadata/items/'): raise OSError(f"HTTP {r.status_code}: {(r.text or '')[:150]}")
    except (OSError, ValueError, requests.exceptions.RequestException) as e:
        logging.warning(f"        ⚠️ Cover of '{title}' not copied to ABS metadata ({e}) - it stays in the book folder")
        return False
    try:  # optional check: ABS serves the same bytes now
        same = abs_session.get(f"{ABS_URL}/api/items/{iid}/cover", params={'raw': 1}, timeout=60).content == rb.content
    except requests.exceptions.RequestException: same = None
    journal_change(iid, key, title, 'cover', cover_path, new, 'cover_to_metadata', {'cover_move': True})
    with IO_LOCK:  # F534 (round 72/73): the same cover only moved - a pending replacement retry stays valid (real runs: COVER_RETRY is saved only there)
        if (COVER_RETRY.get(key) or {}).get('replace'): COVER_RETRY[key]['moved'] = True
    logging.info(f"        🖼️ Cover copied from the book folder to ABS metadata: {new}{'' if same is not False else ' (bytes differ - check)'}")
    with IO_LOCK: COVERS_SET.add(iid)
    return True

MATCH_CHAPTERS = os.getenv('MATCH_CHAPTERS', 'true').lower() == 'true'  # take Audible's chapters for poorly chaptered files (user 2026-11-10)
CHAPTER_REGION = {'www.audible.com': 'us', 'www.audible.de': 'de', 'www.audible.co.uk': 'uk', 'www.audible.ca': 'ca', 'www.audible.com.au': 'au',
                  'www.audible.fr': 'fr', 'www.audible.it': 'it', 'www.audible.es': 'es', 'www.audible.in': 'in', 'www.audible.co.jp': 'jp'}
RE_GENERIC_CH = re.compile(r'(?i)^\s*(?:chapter|kapitel|track|part|teil|ch\.?|cd\s*\d+\s*-?\s*track|file|datei|section|\d+\s*[-.]?)?\s*\d{0,4}\s*$')

def chapters_poor(chs, dur):
    """ABS chapters worth replacing: none, a single one, only generic names ('Chapter 7', 'Track 03', '12'), or running past the end."""
    if not chs or len(chs) <= 1: return 'no chapters' if not chs else 'a single chapter'
    if dur and any(float(c.get('end') or 0) > dur + 30 for c in chs): return 'chapters run past the end of the file'  # a few seconds over the end is usual (rounding)
    if dur and max(float(c.get('end') or 0) for c in chs) < dur - max(300, 0.03 * dur):
        return 'chapters end long before the file does'  # chapter loop 2026-11-15: '1% Lifesteal 2' 997 of 1205 min (marks of another volume)
    if all(RE_GENERIC_CH.match(str(c.get('title') or '')) for c in chs): return 'only numbered chapters without names'
    import chapter_audio as CA_
    if CA_.numbered_parts(chs): return 'only numbered chapters without names'  # 2026-11-26: 'And Another Thing 1-9', '2-9' ... (file parts)
    if dur and dur / len(chs) > 3 * 3600: return 'only a few marks hours apart (file parts)'  # 2026-11-26: Reality Dysfunction 41 h, 'pt.1' / 'pt.2'
    return None

RE_CHAPTER_EXTRA = re.compile(r"(?i)credits|bonus|excerpt|preview|sneak peek|story continues|bloopers|teaser|about the author|acknowledg|"
                              r"also by|coming soon|an interview|conversation (?:with|between)")  # Audible chapters a file may lack (bonus, credits)

def core_runtime(asin, aud):
    """F321 (parallel review round 7): Audible's length WITHOUT extra chapters (preview, credits) - the same measure as chapter_check's
    core_len (Legends & Lattes: 57 min end credits made every run flag 'incomplete' again, every chapter check cleared it)."""
    try:
        ch = audible_chapters(asin, aud.get('domain'))
        core_ = sum(float(c[1]) for c in (ch[0] if ch else None) or [] if not RE_CHAPTER_EXTRA.search(c[2] or ''))  # F337: no chapter_check import
        return core_ or float(aud.get('runtime_sec') or 0)
    except Exception: return float(aud.get('runtime_sec') or 0)

def audible_chapters(asin, domain):
    """Audible's chapter list (Audnexus, the source ABS itself uses for 'Find chapters'): ([(start_s, length_s, title)], intro_s, outro_s)."""
    reg = CHAPTER_REGION.get(domain or 'www.audible.com', 'us')
    throttle('audible_api', 'api.audnex.us')
    try:
        r = requests.get(f"https://api.audnex.us/books/{asin}/chapters", params={'region': reg}, headers={"User-Agent": FIXED_USER_AGENT}, timeout=20)
        j = r.json() if r.status_code == 200 else None
    except (requests.RequestException, ValueError): j = None
    if not isinstance(j, dict) or not isinstance(j.get('chapters'), list) or not j['chapters']: return None
    try:  # F101: a malformed answer (no startOffsetMs, text instead of numbers) is 'no chapter list', never an exception
        chs = [(float(c['startOffsetMs']) / 1000, float(c['lengthMs']) / 1000, str(c.get('title') or '').strip()) for c in j['chapters']
               if isinstance(c, dict) and c.get('lengthMs') is not None]
        if not chs: return None  # code loop 2026-12-01 (F148): no usable entry left - '([], ...)' made match_chapters fail on chs[-1]
        return chs, float(j.get('brandIntroDurationMs') or 0) / 1000, float(j.get('brandOutroDurationMs') or 0) / 1000
    except (KeyError, TypeError, ValueError): return None

def match_chapters(abs_chs, dur, aud):
    """New chapter list or (None, reason). Reliable only:
    (1) the file length equals Audible's (<= 5 s): Audible's chapters as they are;
    (2) the file has its own markers and their LENGTHS match Audible's one by one (inner chapters <= 3 s, the whole list shifted by
        a fixed offset - intro/outro cut differently): Audible's names on the file's own times;
    (3) no usable markers, the difference (<= 2 min) is exactly Audible's brand intro and/or outro (<= 3 s): shifted by the intro."""
    chs, intro, outro = aud
    total = chs[-1][0] + chs[-1][1]
    diff = dur - total
    mk = lambda starts, titles: [{'id': i, 'start': round(max(0.0, st), 3), 'end': round(starts[i + 1] if i + 1 < len(starts) else dur, 3), 'title': t or f"Chapter {i + 1}"}
                                 for i, (st, t) in enumerate(zip(starts, titles))]
    titles = [c[2] for c in chs]
    if intro and abs(diff) >= 1.5 and (abs(-diff - intro) <= 1 or abs(-diff - intro - outro) <= 1):  # the file lacks Audible's intro: shift by it
        return mk([0.0] + [c[0] - intro for c in chs[1:]], titles), f"the file lacks Audible's intro ({diff:+.1f} s)"
    if abs(diff) <= 5:
        return mk([c[0] for c in chs], titles), f"length matches Audible ({diff:+.1f} s)"
    an = anchor_align(abs_chs, chs, dur)
    if an:  # Audible's starts moved by the measured offset, cut at the end of the file (marks past the end are dropped)
        off = an[0]
        # F212 (parallel review round 2): names were copied BY POSITION whenever the counts were equal - a file that splits one chapter and
        # lacks the end credits shifted every later name by one. Only when the marks really pair one by one (all but one within 2 s)
        pos_ok_ = abs_chs and len(abs_chs) == len(chs) and sum(abs(float(abs_chs[i].get('start') or 0) - (chs[i][0] + off)) <= 2
                                                                 for i in range(1, len(chs))) >= max(0, an[1] - 1)
        if pos_ok_ and max(float(c.get('end') or 0) for c in abs_chs) <= dur + 2:
            # big run 2026-11-28 ('He Who Fights with Monsters 10': 95 marks, 93/94 at Audible's starts, offset -42.6 s): the file's own
            # marks ARE Audible's chapters - their times stay, only the names come from Audible (the shift put credits before 0 s)
            return [{'id': i, 'start': float(c['start']), 'end': float(c['end']), 'title': titles[i] or c.get('title')} for i, c in enumerate(abs_chs)], \
                   f"the file's chapter marks sit at Audible's chapter starts ({an[1]}/{an[2]}, offset {off:+.1f} s): Audible's names on the file's marks"
        starts = [0.0] + [c[0] + off for c in chs[1:]]
        keep = [i for i, st in enumerate(starts) if st < dur - 1 and (i == 0 or st > 0.5)]  # a mark moved before the file start is gone
        t_ = [titles[i] for i in keep]
        head_ = [i for i in range(1, len(starts)) if starts[i] <= 0.5]
        if head_: t_[0] = titles[head_[-1]]  # F213: the file lacks the opening credits - its first chapter is the one that starts at 0 now
        return mk([starts[i] for i in keep], t_), f"the file's chapter marks sit at Audible's chapter starts ({an[1]}/{an[2]}, offset {off:+.1f} s)"
    if dm := drifting_marks(abs_chs, chs, dur): return dm
    if pm := positional_marks(abs_chs, chs, dur): return pm
    if abs(diff) > 120: return None, f"length differs by {diff:+.0f} s"
    if abs_chs and len(abs_chs) == len(chs) and len(chs) >= 3 and max(float(c.get('end') or 0) for c in abs_chs) <= dur + 2:  # broken marks (past the end) are no anchor
        al = [float(c['end']) - float(c['start']) for c in abs_chs]
        if all(abs(a - b[1]) <= 3 for a, b in list(zip(al, chs))[1:-1]) and abs(al[0] - chs[0][1]) <= 125 and abs(al[-1] - chs[-1][1]) <= 125:
            return [{'id': i, 'start': float(c['start']), 'end': float(c['end']), 'title': titles[i] or c.get('title')} for i, c in enumerate(abs_chs)], \
                   "the file's own chapter marks match Audible's chapter lengths"
    for shift, why in ((intro + outro, 'intro + outro'), (intro, 'intro'), (outro, 'outro')):
        if shift and abs(-diff - shift) <= 3:
            off = intro if why != 'outro' else 0.0
            return mk([0.0] + [c[0] - off for c in chs[1:]], titles), f"the file lacks Audible's {why} ({diff:+.1f} s)"
    if len(abs_chs or []) <= 1 and abs(diff) <= CH_LOOSE_SECONDS:
        # user 2026-11-24 (3 books by hand, ~30 s off): a file WITHOUT chapters of the same (verified) recording gets Audible's chapters
        # as they are - what ABS's own 'Find chapters' gives; a mark off by a few seconds beats no chapters at all
        starts = [c[0] for c in chs]
        keep = [i for i, st in enumerate(starts) if st < dur - 1]
        return mk([starts[i] for i in keep], [titles[i] for i in keep]), f"the file has no chapters, length within {CH_LOOSE_SECONDS:g} s of Audible ({diff:+.1f} s)"
    return None, f"length differs by {diff:+.0f} s and no reliable alignment"

CH_LOOSE_SECONDS = 60
CHAPTER_AUDIO = os.getenv('CHAPTER_AUDIO', 'true').lower() == 'true'  # Audible's chapters on the file's own pauses (chapter_audio.py, 2026-11-25)
SILENCE_CACHE_DIR = os.path.join(SCRIPT_DIR, 'cache', 'silences')

def audio_chapters(iid, key, title, item_data, abs_chs, abs_dur, aud_ch, source='audible_chapters_audio', verified=False):
    """Audible's chapters aligned on the pauses of the audio file (the file is only read). Returns (written, reason)."""
    import chapter_audio as CA
    if not (CHAPTER_AUDIO and MATCH_CHAPTERS): return False, 'pause analysis off'
    if not CA.available(): return False, 'ffmpeg missing'
    try:
        sil = CA.book_silences(item_data, SILENCE_CACHE_DIR)
        if sil is None: return False, 'the audio file cannot be read here'
        new, why = CA.decide(abs_chs, abs_dur, aud_ch, sil)
        if not new and verified and ('do not line up' in why or 'too few measurable pauses' in why):  # 2026-11-26: same master without telling pauses (Snow Crash): Audible's list as it is
            new, why = (lambda r: r if r[0] else (None, why))(CA.loose_chapters(abs_chs, abs_dur, aud_ch, sil))
    except Exception as e:  # the pause analysis is an extra: it never costs the book its other updates
        logging.warning(f"        ⚠️ Pause analysis failed: {type(e).__name__}: {e}"); return False, 'pause analysis failed'

    if not new: return False, why
    if same_chapters(new, abs_chs):
        # night chapter run 2026-11-29 (Excalibur, Eulalia!, 'How to Break a Dragon's Heart'): Audible's list on the pauses was written
        # again on every run - the book has it already (no write; callers never write another list for SAME_CH_WHY)
        return False, SAME_CH_WHY
    if abs_set_chapters(iid, key, title, new, abs_chs, source):
        logging.info(f"        📑 Chapters {'would be ' if DRY_RUN else ''}taken from Audible, aligned on the file's pauses: {len(new)} ({why})")
        return True, why
    return False, 'write failed'

DUP_MIN_EXCESS = 120  # F638: seconds a file must be longer than Audible's edition before its pauses are searched for audio twice (constant)

def repeated_audio(item_data, excess):
    """F638: ((start_s, span_s, pauses, shift_s), True) when one stretch of the file's audio comes again right after itself and that
    repeat explains the file's extra length over Audible's edition (shift within 0.8-1.25 x the excess: Scarred 25.2 min for +22.6 min,
    Heaven's River 25.0 for +25.9). A repeat that does not explain it (a re-used status screen or recap of a LitRPG, 0 min extra: The
    Guardian Guild, Columbus Day) never counts. (None, read) otherwise - read: the pauses were known (by day only the cached ones)."""
    import chapter_audio as CA
    if not CA.available(): return None, False
    try: sil = CA.book_silences(item_data, SILENCE_CACHE_DIR)
    except Exception as e:
        logging.warning(f"        ⚠️ Pause analysis failed: {type(e).__name__}: {e}"); return None, False
    if sil is None: return None, False
    r = CA.repeated_span(sil)
    if not r or not 0.8 * excess <= r[3] <= 1.25 * excess: return None, True
    return (r[1], r[2] - r[1], r[0], r[3]), True

SAME_CH_WHY = "the book's chapters are Audible's on the file's pauses already"  # audio_chapters: nothing written, nothing to write (constant)
RE_CREDITS_CH = re.compile(r'(?i)^\s*(?:opening|end|closing)\s+credits\s*$')
DRIFT_MARKS_WHY = "the file's own marks are Audible's chapters"

def drifting_marks(abs_chs, chs, dur, tol=3.0, max_rate=0.003):
    """2026-11-27 Moon Over Soho: the file's 14 numbered marks ('Moon Over Soho Chapter 01') are Audible's 14 chapters, but they drift
    from -7 s to +12 s (another master, a little slower) - no constant offset, so anchor_align misses them. One mark per Audible chapter
    (credits aside) and every inner mark within tol of ONE straight line through Audible's starts (slope within max_rate of 1):
    Audible's names on the file's own times, positions unchanged. Returns (chapters, why) or None."""
    own = sorted(abs_chs or [], key=lambda c: float(c.get('start') or 0))
    real = [c for c in chs if not RE_CREDITS_CH.match(c[2] or '')]
    if len(own) < 5 or len(own) != len(real) or all(RE_GENERIC_CH.match(c[2] or '') for c in real): return None
    nums = [re.search(r'(\d+)\s*$', str(c.get('title') or '')) for c in own]
    if all(nums) and [int(m.group(1)) for m in nums] != list(range(1, len(own) + 1)): return None  # numbered marks out of order
    x, y = [c[0] for c in real[1:]], [float(c.get('start') or 0) for c in own[1:]]
    mx, my = sum(x) / len(x), sum(y) / len(y)
    sxx = sum((a - mx) ** 2 for a in x)
    if not sxx: return None
    b = sum((a - mx) * (c - my) for a, c in zip(x, y)) / sxx
    a0 = my - b * mx
    res = max(abs(c - (a0 + b * a)) for a, c in zip(x, y))
    if abs(b - 1) > max_rate or res > tol or abs(a0) > 150 or float(own[0].get('start') or 0) > max(5.0, a0 + b * real[0][0] + tol): return None
    if all(str(o.get('title') or '') == (r[2] or '') for o, r in zip(own, real)): return None  # the names are Audible's already
    out = [{'id': i, 'start': float(o.get('start') or 0), 'end': float(own[i + 1].get('start') or 0) if i + 1 < len(own) else float(o.get('end') or dur),
            'title': r[2] or o.get('title')} for i, (o, r) in enumerate(zip(own, real))]
    return out, f"{DRIFT_MARKS_WHY} ({len(own) - 1} inner marks within {res:.1f} s of one line, drift {(b - 1) * 100:+.3f} %): Audible's names on the file's times"

def positional_marks(abs_chs, chs, dur, max_dev=60.0):
    """Loop 2026-11-29 (Insurgent: 47 marks 'Kapitel N' for Audible's 47 named chapters, up to 23 s off and in no straight line - another
    master, so neither the pauses nor drifting_marks prove them; Tower Lord '02-44'): the file's own NUMBERED marks pair one by one with
    Audible's chapters - same count (with or without the credits), each mark within max_dev of Audible's start scaled to the file's
    length AND nearer to its own Audible chapter than to either neighbour. Audible's names on the file's own times, positions unchanged.
    (A count that only happens to be equal - Song of Susannah, the Demon Wars books, 300-7000 s off - never pairs.) Returns (chapters, why) or None."""
    own = sorted(abs_chs or [], key=lambda c: float(c.get('start') or 0))
    if len(own) < 5 or not chs or not dur or chapters_poor(own, dur) != 'only numbered chapters without names': return None
    if all(RE_GENERIC_CH.match(c[2] or '') for c in chs): return None
    total = chs[-1][0] + chs[-1][1]
    if not total: return None
    for lst in (chs, [c for c in chs if not RE_CREDITS_CH.match(c[2] or '')]):
        if len(lst) != len(own): continue
        t = [c[0] * dur / total for c in lst]
        dev = [abs(float(o.get('start') or 0) - t[i]) for i, o in enumerate(own)]
        if max(dev) > max_dev or any(abs(float(o.get('start') or 0) - t[j]) <= dev[i] for i, o in enumerate(own) for j in (i - 1, i + 1) if 0 <= j < len(t)):
            continue
        out = [{'id': i, 'start': float(o.get('start') or 0), 'end': float(own[i + 1].get('start') or 0) if i + 1 < len(own) else float(o.get('end') or dur),
                'title': lst[i][2] or o.get('title')} for i, o in enumerate(own)]
        return out, f"the file's own {len(own)} numbered marks pair one by one with Audible's chapters (each within {max(dev):.0f} s): Audible's names on the file's times"
    return None

def anchor_align(abs_chs, chs, dur, need=0.9):
    """The file's own chapter marks sit where Audible's chapters start, up to one constant offset (Audible's intro cut differently):
    >= need of Audible's chapter starts have a file mark within 2 s after the offset. Returns (offset, matched, total) or None.
    Proves the chapter structure even when the marks run past the end of the file (marks made for the longer Audible file)."""
    starts = sorted(float(c.get('start') or 0) for c in abs_chs or [])
    inner = [c[0] for c in chs[1:]]
    if len(starts) < 3 or len(inner) < 2: return None
    near = lambda x: min(starts, key=lambda y: abs(y - x))
    diffs = sorted(near(x) - x for x in inner)
    off = diffs[len(diffs) // 2]
    hit = sum(1 for x in inner if abs(near(x + off) - (x + off)) <= 2)
    return (off, hit, len(inner)) if hit >= need * len(inner) and abs(off) <= 150 else None

def anthology_editor(aud_authors_raw):
    """Import check 2026-11-29 (Unfettered II/III: Audible 'Shawn Speakman - editor, Lev Grossman, ...'): when Audible's FIRST credit is an
    editor, the product is an edited volume and that editor is its main author. Returns his name without the role suffix, else None."""
    from abs_series import EDITOR_ROLE_RE, role_base
    a0 = next((a for a in aud_authors_raw or [] if isinstance(a, str) and a.strip()), None)
    return role_base(a0) if a0 and EDITOR_ROLE_RE.search(a0) else None

def editor_lead(abs_authors, order_, aud_authors_raw):
    """Import check 2026-11-29 ('Unfettered II': 'Shawn Speakman - editor' + Brandon Sanderson put IN FRONT - the editor then counted as a
    role credit behind a real author and went): ABS's first author stays first when the co-author order would move him back and he is the
    anthology's editor (the ABS name carries the editor suffix, or Audible credits that person as editor). Returns [that author] or []."""
    from abs_series import EDITOR_ROLE_RE, role_base
    if not abs_authors or any(match_author([abs_authors[0]], b_) for b_ in order_ or []): return []
    a0 = abs_authors[0]
    eds = [role_base(x) for x in aud_authors_raw or [] if isinstance(x, str) and EDITOR_ROLE_RE.search(x)]
    return [a0] if EDITOR_ROLE_RE.search(a0) or any(match_author([a0], e_) for e_ in eds) else []

def publisher_credit(name, publisher):
    """An author credit that is the book's publisher: a company name ('Portal Books', '... Press', '... Publishing') spelled like Audible's
    publisher. A self-publishing author's own name as publisher ('Will Wight') is no company name and never counts."""
    k = lambda x: re.sub(r'[^a-z0-9]', '', fold_accents(x or '').lower())
    return bool(name and publisher and k(name) == k(publisher)
                and re.search(r'(?i)\b(?:books|publishing|publishers?|press|studios?|media|audio|entertainment|productions|publications|llc|inc|ltd)\b', name))

def main_author_first(abs_authors, aud_authors_raw):
    """User 2026-11-29: the main author stands first. ABS lists a book's authors in the order they were linked to it (bookAuthors.createdAt),
    a co-author added later can never be put in front by a write. Main author = Audible's FIRST credit (an editor credit counts by its name,
    any other role credit - translator, illustrator - means no main author is known). Only when exactly one ABS author is that name
    (spelled the same) and he is not first already. Returns the new order (him first, the others as they were) or None."""
    from abs_series import EDITOR_ROLE_RE, ROLE_CREDIT_RE, role_base
    if not abs_authors or len(abs_authors) < 2: return None
    a0 = next((x for x in aud_authors_raw or [] if isinstance(x, str) and x.strip()), None)
    from abs_series import AUTHOR_NOTE_RE
    if a0 and AUTHOR_NOTE_RE.search(a0): a0 = AUTHOR_NOTE_RE.sub('', a0).strip()  # 'Ellen Datlow - author/editor' is an author credit
    if not a0 or (ROLE_CREDIT_RE.search(a0) and not EDITOR_ROLE_RE.search(a0)): return None
    k = lambda x: re.sub(r'[^a-z0-9]', '', fold_accents(role_base(x) if EDITOR_ROLE_RE.search(x or '') else (x or '')).lower())
    hit = [a for a in abs_authors if k(a) and k(a) == k(a0)]
    if not hit:
        # F621 (authors loop round 1, Celestial Citadel: ABS 'Eden Hudson, James A. Hunter', Audible 'James Hunter, Eden Hudson'): a
        # middle initial alone makes no other person - also matched without it (still exactly one ABS author; his spelling stays)
        k = lambda x: mid_initial_key(role_base(x) if EDITOR_ROLE_RE.search(x or '') else (x or ''))
        hit = [a for a in abs_authors if k(a) and k(a) == k(a0)]
    if len(hit) != 1 or k(abs_authors[0]) == k(a0): return None
    return hit + [a for a in abs_authors if a != hit[0]]


def mid_initial_key(name):
    """F621: a person key without single-letter MIDDLE initials - 'James A. Hunter' = 'James Hunter'. First and last name need >= 2
    letters ('J. A. Hunter' gives no key), else ''."""
    t = re.findall(r'[a-z0-9]+', fold_accents(name or '').lower())
    if len(t) < 2 or len(t[0]) < 2 or len(t[-1]) < 2: return ''
    return ''.join([t[0]] + [w for w in t[1:-1] if len(w) >= 2] + [t[-1]])


def _one_edit(x, y):
    """F621: x and y one letter apart - one letter replaced, added or dropped, or two neighbours swapped ('Roberst' / 'Roberts')."""
    if x == y: return False
    if len(x) == len(y) and (d := [i for i in range(len(x)) if x[i] != y[i]]) and len(d) == 2 and d[1] == d[0] + 1 \
            and x[d[0]] == y[d[1]] and x[d[1]] == y[d[0]]: return True
    return abs(len(x) - len(y)) <= 1 and _edits(x, y) == 1


def audible_author_spelling(abs_authors, aud_authors, folder):
    """F621 (authors loop round 1): Audible's spelling of an author of the SAME product when the author folder (first path part) is
    spelled exactly like Audible and ONE ABS author differs from it only (a) by one letter in one word of >= 4 letters, same first letter
    ('Nora Roberst' / 'Nora Roberts'), or (b) by accents Audible has more of ('Derek Kunsken' / 'Derek Künsken'). Two people one letter apart stay apart
    unless the folder names Audible's form. Returns the new list (same order) or None."""
    nfc = lambda s: unicodedata.normalize('NFC', str(s or '')).strip()
    fo = nfc(folder)
    if not fo or not abs_authors: return None
    tgt = next((nfc(b) for b in aud_authors or [] if isinstance(b, str) and nfc(b) == fo), None)
    if not tgt or any(nfc(a) == tgt for a in abs_authors): return None
    n_acc = lambda s: sum(c != fold_accents(c) for c in s)

    def near(a):
        a = nfc(a)
        if a == tgt: return False
        if fold_accents(a) == fold_accents(tgt): return n_acc(tgt) > n_acc(a)  # (b) accents only - added, never dropped ('Kurmaić')
        wa, wb = fold_accents(a).lower().split(), fold_accents(tgt).lower().split()
        if len(wa) != len(wb) or len(wa) < 2: return False
        diff = [(x, y) for x, y in zip(wa, wb) if x != y]
        if len(diff) != 1: return False
        x, y = diff[0]
        return x.isalpha() and y.isalpha() and min(len(x), len(y)) >= 4 and x[0] == y[0] and _one_edit(x, y)  # (a)
    hit = [a for a in abs_authors if near(a)]
    if len(hit) != 1: return None
    return [tgt if a == hit[0] else a for a in abs_authors]

def abs_link_order(cur, new):
    """F400 (round 33): the author order ABS ends with after ONE PATCH of new on a book that has cur - the surviving links keep their
    order, added names come after them (ABS sorts bookAuthor by createdAt)"""
    surv = [c for c in cur if c in new]
    return surv + [n for n in new if n not in surv]


def abs_author_order(iid, key, title, cur, new, source):
    """Writes the author ORDER new (same names as cur): the co-authors are unlinked and linked again, so they come after the main author.
    The main author himself is never unlinked. ABS deletes an author only when he has no books AND no ASIN, description or photo - such an
    empty entry comes back by name with the second write. Journaled as ONE change cur -> new (an undo never leaves only the main author)."""
    if cur == new or (sorted(cur) != sorted(new) and abs_link_order(cur, new) == new): return False  # F400: also a rename / addition up front
    if listing_value('authors', new) in _UNDONE_VAL.get((key, 'authors'), ()): return False
    if not DRY_RUN:
        try: r = abs_session.patch(f"{ABS_URL}/api/items/{iid}/media", json={'metadata': {'authors': [{'name': new[0]}]}}, timeout=30)
        except requests.exceptions.RequestException as e_: r = e_
        if isinstance(r, Exception) or r.status_code != 200:
            # code loop 2026-11-30 (F86): a timeout can come AFTER ABS took the first call - the co-authors would be off the book with no
            # journal entry. The full old list is linked again before giving up
            for i_ in range(3):
                try:
                    if abs_session.patch(f"{ABS_URL}/api/items/{iid}/media", json={'metadata': {'authors': [{'name': n} for n in cur]}}, timeout=30).status_code == 200: break
                except requests.exceptions.RequestException: pass
                time.sleep(2 * (i_ + 1))
            logging.error(f"        ❌ ABS update failed for '{title}' ({getattr(r, 'status_code', type(r).__name__)}): {str(getattr(r, 'text', r))[:200]}"); return False
        for i_ in range(3):
            try:
                r = abs_session.patch(f"{ABS_URL}/api/items/{iid}/media", json={'metadata': {'authors': [{'name': n} for n in new]}}, timeout=30)
                if r.status_code == 200: break
            except requests.exceptions.RequestException: pass
            time.sleep(2 * (i_ + 1))
        else:
            # the co-authors are off the book: journaled as that change, so the history / undo brings them back
            logging.error(f"        ❌ '{title}': the co-authors {new[1:]} could not be linked again - undo the 'authors' change in the history")
            journal_change(iid, key, title, 'authors', [{'name': n} for n in cur], [{'name': new[0]}], source); return False
    journal_change(iid, key, title, 'authors', [{'name': n} for n in cur], [{'name': n} for n in new], source)
    if not DRY_RUN:
        with IO_LOCK:
            LAST_WRITTEN.setdefault(key, {})['authors'] = {'ours': listing_value('authors', new), 'old': listing_value('authors', cur)}
            OUR_WRITTEN.add(key)
    return True

def same_chapters(a, b, tol=0.5):
    """Two chapter lists are the same: same count, starts within tol seconds, same titles (whitespace aside)."""
    if not a or not b or len(a) != len(b): return False
    t = lambda x: re.sub(r'\s+', ' ', str(x.get('title') or '')).strip()
    return all(abs(float(x.get('start') or 0) - float(y.get('start') or 0)) <= tol and t(x) == t(y) for x, y in zip(a, b))

def abs_set_chapters(iid, key, title, new, old, source):
    """Write chapters (own ABS endpoint), journaled like every write; undo writes the old list back."""
    # audit 2026-11-28: one cached Audible chapter list carries tabs ('Chapter 1\t') - titles are written without control characters
    new = [dict(c, title=re.sub(r'\s+', ' ', re.sub(r'[\x00-\x1f\x7f]', ' ', str(c.get('title') or ''))).strip()) for c in new]
    # big run 2026-11-28 (HWFM 10: 'Opening Credits' 0 -> -21.8 s): a list with a negative time, an end before its start or starts that go
    # back is never written
    if not new or any(float(c.get('start') or 0) < 0 or float(c.get('end') or 0) < float(c.get('start') or 0) for c in new) \
            or any(float(b.get('start') or 0) < float(a.get('start') or 0) for a, b in zip(new, new[1:])):
        logging.warning(f"        ⚠️ Chapters for '{title}' not written: the new list has times that go back or below 0 s ({source})"); return False
    if key and not str(source).startswith(('applied:', 'review', 'manual', 'book_page')) and undone_before(key, 'chapters', new):
        logging.info(f"        ↩️ Chapters for '{title}' not written: you undid this chapter list before ({source})"); return None  # F236; F340: None = a rule skip (falsy)
    if not DRY_RUN:
        try: r = abs_session.post(f"{ABS_URL}/api/items/{iid}/chapters", json={'chapters': new})
        except requests.exceptions.RequestException:
            # F523 (round 63): a timeout AFTER ABS took the list left it without journal (no undo) - read back once
            try: took_ = same_chapters(new, ((abs_session.get(f"{ABS_URL}/api/items/{iid}", timeout=30).json().get('media') or {}).get('chapters') or []))
            except Exception: took_ = False
            if not took_: raise
            logging.info("        ℹ️ ABS answered late but has the new chapters: journaled")
            r = type('R', (), {'status_code': 200, 'text': ''})()
        if r.status_code != 200:
            logging.error(f"        ❌ Chapter update failed for '{title}' (HTTP {r.status_code}): {r.text[:150]}"); return False
    journal_change(iid, key, title, 'chapters', [{k: c.get(k) for k in ('start', 'end', 'title')} for c in old or []],
                   [{k: c.get(k) for k in ('start', 'end', 'title')} for c in new], source)
    return True

def runtime_mismatch(abs_sec, aud_sec):
    """True if ABS file duration and Audible runtime differ by more than both tolerances (other edition)."""
    if not abs_sec or not aud_sec: return False
    diff = abs(float(abs_sec) - float(aud_sec))
    return diff > RUNTIME_TOLERANCE_MIN * 60 and diff > float(aud_sec) * RUNTIME_TOLERANCE_PCT / 100

_CORRUPT_KEPT = set()  # paths whose unreadable content was already copied aside in this process
COMPACT_JSON = frozenset({'audible_chapters.json', 'series_members.json', 'summary_index.json'})  # I8: caches written without indentation
_RW_BLOCKED = set()   # F135: paths that could not be read AND not be copied aside - not written until a read works again

def redownload_flag(key, item_data, kind, reason, **extra):
    """Hand a book whose audio FILE is the problem (incomplete, damaged, chapters that fit no Audible edition) to the audiobook chain for a
    redownload (user 2026-11-26). {key: {item_id, title, authors, narrators, asin, path, kind, reason, since, updated}} in REDOWNLOAD_FILE;
    nothing in ABS changes. Not in a test run."""
    full_ = extra.pop('full', False)  # F295: the caller knows the file is full length (never stored in the order)
    if DRY_RUN: return
    from chapter_audio import duplicate_audio as _dupa
    if (dup_ := _dupa(item_data)):
        # improvement 2026-12-02 (I13, after F168): a file ABS lists twice is no reason for a redownload - whoever calls this, never handed on
        logging.info(f"      -> not handed to the chain ({kind}): ABS lists {', '.join(dup_)} twice - the file itself is fine"); return
    md = ((item_data or {}).get('media') or {}).get('metadata') or {}
    with IO_LOCK:
        cur = rw_json(REDOWNLOAD_FILE) or {}
        old = cur.get(key) or {}
        if old.get('kind') == 'incomplete' and kind != 'incomplete' and full_:
            old = {}  # F295 (parallel review round 6): the file is full length now - the stale 'incomplete' order (missing_min) becomes this kind
        elif old.get('kind') == 'incomplete' and kind != 'incomplete':
            # code loop 2026-11-30 (F107): one entry per book - a 'chapters' flag replaced the 'incomplete' order, and once the chapters fit
            # (clear_ok, file still short) the whole order was gone. A complete new file fixes both: the incomplete order stays
            logging.info(f"      -> the book is on the redownload list as incomplete already - kept (a complete file fixes the {kind} problem too)")
            return
        cur[key] = dict(extra, item_id=(item_data or {}).get('id'), title=md.get('title'), authors=[a.get('name') if isinstance(a, dict) else a for a in md.get('authors') or []],
                        narrators=md.get('narrators') or [], asin=md.get('asin'), path=(item_data or {}).get('relPath') or (item_data or {}).get('path'),
                        duration_min=round(float(((item_data or {}).get('media') or {}).get('duration') or 0) / 60), kind=kind, reason=reason,
                        since=old.get('since') or datetime.now().strftime('%Y-%m-%d %H:%M'), updated=datetime.now().strftime('%Y-%m-%d %H:%M'))
        rw_json(REDOWNLOAD_FILE, cur)

REVIEW_EXPORT_FILE = os.path.join(SCRIPT_DIR, 'review.json')  # the whole review list, machine-readable, for the audiobook chain (2026-11-26)
REDOWNLOAD_STATUS_FILE = os.path.join(SCRIPT_DIR, 'redownload_status.json')  # written by the chain: {key: {status, note, ts}}
# F613 (2026-12-08): written by the user script abs_scan_error_notify - audio files ABS cannot read (epoch<TAB>lib_item key<TAB>host path).
# The script drops a line when the file is gone or newer than the request (the chain swapped it), so the order ends by itself
BROKEN_AUDIO_FILE = os.path.join(SCRIPT_DIR, 'broken_audio.tsv')

def broken_audio():
    """F613: [(key, file name)] of the unreadable audio files the ABS scan reported (lines without a library key are skipped)."""
    out = []
    try:
        with open(BROKEN_AUDIO_FILE, encoding='utf-8') as f_:
            for ln in f_:
                p_ = ln.rstrip('\n').split('\t')
                if len(p_) == 3 and '_' in p_[1] and p_[2].strip(): out.append((p_[1], os.path.basename(p_[2])))
    except OSError: pass
    return out
FIX_BY_DOWNLOAD = frozenset({'chapters', 'incomplete'})  # review kinds a new audio file can solve (constant)

def export_review():
    """review.json = ONE list for the audiobook chain (its proposal 2026-11-26, user: as little as possible on the review list): every book
    on the redownload list (fix 'download') plus every open review entry ('download' for chapters/incomplete, else 'user' - data the user
    decides). Same fields as redownload.json; review entries of a book are under 'review'. Real runs only."""
    if DRY_RUN: return
    with IO_LOCK:
        rd = rw_json(REDOWNLOAD_FILE) or {}
        q_raw = rw_json(REVIEW_FILE) or []
        # code loop 2026-12-01 (F142): a source that could not be read came back empty - review.json (the chain's order list) was written
        # without its download orders and the chain dropped them all. Not exported unless both sources were read
        for p_, v_ in ((REDOWNLOAD_FILE, rd), (REVIEW_FILE, q_raw)):
            try: big_ = os.path.getsize(p_) > 2
            except OSError: big_ = False
            if (not v_ and big_) or not isinstance(v_, (dict, list)):
                logging.warning(f"        ⚠️ review.json not written: {os.path.basename(p_)} could not be read (the chain keeps its orders)"); return
        q = [x for x in q_raw if isinstance(x, dict) and x.get('status', 'open') == 'open' and x.get('key')]
        res = rw_json(RESULTS_FILE, track=False) or {}
        out = {k: dict(v, fix='download', review=[]) for k, v in rd.items()}
        for x in q:
            k = x['key']; e_ = {'kind': x.get('kind'), 'reason': x.get('reason'), 'candidate': x.get('candidate')}
            if k not in out:
                r = res.get(k) or {}
                out[k] = {'item_id': k.split('_', 1)[-1], 'title': x.get('title') or r.get('title'), 'authors': [r['author']] if r.get('author') else [],
                          'narrators': [], 'asin': r.get('asin'), 'path': None, 'kind': x.get('kind'), 'reason': x.get('reason'),
                          # F293 (parallel review round 6): 'chapters / replaced_file' (the chain's own swap, old chapters shifted) is for the user -
                          # as a download order the chain loaded the book again after its own swap (18 books, 5 downloaded twice)
                          'fix': 'download' if x.get('kind') in FIX_BY_DOWNLOAD and r.get('asin') and x.get('candidate') != 'replaced_file' else 'user',
                          'since': str(x.get('ts') or '')[:16].replace('T', ' '), 'updated': str(x.get('ts') or '')[:16].replace('T', ' '), 'review': []}
            out[k]['review'].append(e_)
        for k, v in out.items():  # F323 (parallel review round 7): from ALL entries, not the first one (order decided download / user)
            if k in rd: continue
            r = res.get(k) or {}
            dl_ = next((e for e in v['review'] if e.get('kind') in FIX_BY_DOWNLOAD and e.get('candidate') != 'replaced_file'), None)
            v['fix'] = 'download' if r.get('asin') and dl_ else 'user'
            if dl_: v['kind'], v['reason'] = dl_.get('kind'), dl_.get('reason')  # F337: the chain repairs by 'kind' ('authors' = unknown repair kind)
        # F613 (2026-12-08, the chain's wish: one path): an audio file ABS cannot read is a download order like a short file - the chain
        # loads the SAME edition and swaps it in place only when the new copy is complete (no ASIN: its status no_asin, nothing loaded)
        for k, fn_ in broken_audio():
            why_ = f'unreadable audio: {fn_}'
            if k not in out:
                r = res.get(k) or {}
                out[k] = {'item_id': k.split('_', 1)[-1], 'title': r.get('title'), 'authors': [r['author']] if r.get('author') else [],
                          'narrators': [], 'asin': r.get('asin'), 'path': None, 'kind': 'incomplete', 'reason': why_,
                          'fix': 'download', 'since': '', 'updated': '', 'review': []}
            elif out[k].get('fix') != 'download':
                out[k].update(kind='incomplete', reason=why_, fix='download')
            if not any(e.get('reason') == why_ for e in out[k]['review']):
                out[k]['review'].append({'kind': 'incomplete', 'reason': why_, 'candidate': 'broken_audio'})
        rw_json(REVIEW_EXPORT_FILE, out)

def redownload_clear(key, kinds=None):
    """The book's file is fine now (chapters fit / complete): off the redownload list (kinds: only these kinds)."""
    if DRY_RUN: return
    with IO_LOCK:
        cur = rw_json(REDOWNLOAD_FILE) or {}
        if key in cur and (kinds is None or cur[key].get('kind') in kinds):
            cur.pop(key); rw_json(REDOWNLOAD_FILE, cur)

_LOADED = {}  # path -> {key: fingerprint} of a shared per-book state file as THIS process read it last

def _merged_files():
    return {RESULTS_FILE, SOURCE_STATE_FILE, HISTORY_FILE, FAILED_FILE, RECHECK_FILE, GR_CACHE_FILE, HC_CACHE_FILE, COVER_STATE_FILE, COVER_RETRY_FILE, LAST_WRITTEN_FILE}  # F225: last_written too

def _base_of(path, d):
    """Merge base of a state file: per book, and for source_state.json per book AND source (F513)."""
    if path == SOURCE_STATE_FILE:
        return {k: ({s: _fp(sv) for s, sv in v.items()} if isinstance(v, dict) else _fp(v)) for k, v in d.items()}
    return {k: _fp(v) for k, v in d.items()}

def _fp(v):
    try: return json.dumps(v, sort_keys=True, ensure_ascii=False, default=str)
    except (TypeError, ValueError, RuntimeError): return None

def _merge_onto_file(path, data):
    """2026-11-27 (Moon Over Soho, The Lost Plot): two processes - a run started outside the web UI and the run of the import, or the
    Goodreads background mode - each dumped their WHOLE in-memory copy; the later writer dropped the other's new books. Per-book state
    files are now merged: only the keys THIS process added, changed or removed since it read the file go onto the file as it is now,
    and the other process's changes come into our copy. Caller holds IO_LOCK."""
    base = _LOADED.get(path)
    if base is None or not isinstance(data, dict) or not os.path.exists(path): return data
    try:
        with open(path, 'r', encoding='utf-8') as f: cur = json.load(f)
    except Exception: return data
    if not isinstance(cur, dict): return data
    if path == SOURCE_STATE_FILE:
        # F513 (round 57, Malice / Imaginary Friends lost their 'rating removed by you' mark): one level deeper - only the SOURCES this
        # process changed go onto the file; another process's change of another source of the same book stays
        for k, v in data.items():
            b = base.get(k)
            if isinstance(v, dict) and (isinstance(b, dict) or b is None):  # F517 (round 58): a book new to us merges per source too
                b = b or {}
                ch = {s for s, sv in v.items() if b.get(s, '\0') != _fp(sv)} | {s for s in b if s not in v}
                if not ch: continue
                c = dict(cur.get(k)) if isinstance(cur.get(k), dict) else {}
                for s in ch:
                    if s in v: c[s] = v[s]
                    else: c.pop(s, None)
                cur[k] = c
            elif b is None or isinstance(b, dict) or b != _fp(v): cur[k] = v  # new book / type change / changed non-dict
        for k in [k for k in base if k not in data]: cur.pop(k, None)
        for k in [k for k in data if k not in cur]: data.pop(k, None)  # in place: parallel book threads never see an empty dict
        for k, v in cur.items():
            if data.get(k) is not v: data[k] = v
        return cur
    ours = {k for k, v in data.items() if base.get(k, '\0') != _fp(v)}
    for k in ours: cur[k] = data[k]
    for k in [k for k in base if k not in data]: cur.pop(k, None)
    for k, v in cur.items():  # the other process's books into our copy (a key we did not touch)
        if k not in ours: data[k] = v
    for k in [k for k in data if k not in cur]: data.pop(k, None)
    return cur

def rw_json(path, data=None, track=True):
    # F171 (parallel review 2026-12-02): track=False = an incidental read (export_review): it must not move the merge base of this
    # process - the next write took the other process's new books for 'removed by us'
    try:
        if data is None:
            if not os.path.exists(path): return {}
            try:
                with open(path, 'r', encoding='utf-8') as f: out_ = json.load(f)
                with IO_LOCK: _RW_BLOCKED.discard(path)
                if track and isinstance(out_, dict) and path in _merged_files():
                    with IO_LOCK: _LOADED[path] = _base_of(path, out_)
                return out_
            except Exception as e:
                # an unreadable state file counts as empty (as before), but it is no longer lost silently: the next write would
                # replace it, so a copy is kept and the problem is logged (module logger: never configures logging before main())
                kept = ''
                with IO_LOCK:
                    # code loop 2026-12-01 (F135): a READ error (I/O) could not be copied either - the next write replaced review.json /
                    # redownload.json with the few entries of this run. Such a file is not written until a later read works.
                    # F174 (parallel review 2026-12-02): an OLD .corrupt copy of an earlier incident no longer counts - only a copy made
                    # by THIS process (_CORRUPT_KEPT holds successful copies only)
                    if path not in _CORRUPT_KEPT:
                        try:
                            kept = f"{path}.corrupt-{datetime.now():%Y%m%d-%H%M%S}"
                            import shutil; shutil.copy2(path, kept); _CORRUPT_KEPT.add(path)
                        except OSError: kept = ''
                        if not kept: _RW_BLOCKED.add(path)
                logging.getLogger('abs_ratings').warning(f"⚠️ {os.path.basename(path)} not readable ({type(e).__name__}: {e}) - used as empty" + (f", copy kept: {os.path.basename(kept)}" if kept else ''))
                return {}
        else:
            if path in _RW_BLOCKED:
                logging.getLogger('abs_ratings').warning(f"⚠️ {os.path.basename(path)} not written: it could not be read in this run (nothing overwritten)")
                return None
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with IO_LOCK:  # parallel books: one writer at a time, and a dict changed by another thread is dumped again
                merged = path in _merged_files() and isinstance(data, dict)
                out_ = _merge_onto_file(path, data) if merged else data
                # improvement 2026-12-01 (I8): big pure caches compact (audible_chapters.json 22 MB -> 6.4 MB, written ~14x per chapter run)
                compact_ = os.path.basename(path) in COMPACT_JSON
                for _try in range(5):
                    try: payload = json.dumps(out_, ensure_ascii=False, separators=(',', ':')) if compact_ else json.dumps(out_, indent=4, ensure_ascii=False); break
                    except RuntimeError: time.sleep(0.01)
                else: return None
                tmp_path = path + f".tmp{threading.get_ident()}"
                try:
                    with open(tmp_path, 'w', encoding='utf-8') as f:
                        f.write(payload)
                        f.flush()
                        os.fsync(f.fileno())
                    os.replace(tmp_path, path)
                finally:  # F247 (parallel review round 3): a failed write (disk full) left a 10 MB temp file per try
                    if os.path.exists(tmp_path):
                        try: os.remove(tmp_path)
                        except OSError: pass
                if merged: _LOADED[path] = _base_of(path, out_)
    except Exception as e:
        if data is not None: logging.getLogger('abs_ratings').warning(f"⚠️ {os.path.basename(path)} not written ({type(e).__name__}: {e})")
        return {} if data is None else None

def update_report(src, key, title, author, ident, reason, success):
    if success: reports[src].pop(key, None)
    else: reports[src][key] = {"key": key, "title": title, "author": author, "identifier": ident, "reason": reason, "last_check": datetime.now().strftime("%Y-%m-%d")}

def save_reports():
    for k, v in reports.items(): rw_json(os.path.join(REPORT_DIR, f"missing_{k}.json"), sorted(v.values(), key=lambda x: x['title']))

TASK_FAILED = set()  # F339: library tasks that crashed in this run (run summary = error)

def write_env_file(log_file, start_time, error=None):
    dur = f"{int((datetime.now() - start_time).total_seconds() // 60)}m {int((datetime.now() - start_time).total_seconds() % 60)}s"
    if error: sub, icon, head = "ABS Ratings: Start failed ❌", "alert", "Error"
    elif stats['aborted_ratelimit']: sub, icon, head = "ABS Ratings: Aborted 🛑", "alert", "Rate Limit detected!"
    elif SOURCE_DOWN: sub, icon, head = "ABS Ratings: Source problem ⚠️", "alert", f"{', '.join(s.capitalize() for s in SOURCE_DOWN)} switched off"
    elif LISTING_FAILED or TASK_FAILED:  # F339 (parallel review round 9): reported as 'Success' / 'No changes' - no error push
        sub, icon, head = "ABS Ratings: Error ❌", "alert", '; '.join(([f"library {', '.join(sorted(LISTING_FAILED))} not loaded"] if LISTING_FAILED else []) + sorted(TASK_FAILED))
    elif stats['failed'] > 0 and stats['failed'] == stats['failed_transient']:
        # loop 2026-11-15: a timeout of ABS / a source on single books is no error of the run - those books are retried in the next run
        sub, icon, head = "ABS Ratings: Warning ⚠️", "warning", f"{stats['failed']} book(s) hit a network timeout - retried in the next run"
    elif stats['failed'] > 0: sub, icon, head = "ABS Ratings: Error ❌", "alert", "Error occurred!"
    elif any(stats[k] > 0 for k in ['success', 'recycled', 'asin_found', 'asin_migrated', 'isbn_added', 'meta_updated', 'series_merged']):
        sub, icon, head = ("ABS Ratings: Test run 🧪", "normal", "Test run - nothing written") if DRY_RUN else ("ABS Ratings: Success ✅", "normal", "Update complete")  # F339
    else: sub, icon, head = "ABS Ratings: Info ℹ️", "normal", "No changes"
    
    body = f"Proc: {stats['processed']} | New: {stats['success']} | ManUpd: {stats['manual_retrigger']} | MetaUpd: {stats['meta_updated']} | ASIN+: {stats['asin_found']} | Mig: {stats['asin_migrated']} | ISBN+: {stats['isbn_added']} | Fix: {stats['isbn_repaired']} | NoRatYet: {stats['no_ratings_yet']} | GR-: {stats['gr_missing']} | Cover+: {stats['cover_added']} | Series merged: {stats['series_merged']} | Err: {stats['failed']}"
    if GR_STATE['blocked']: body += " | ⚠️ Goodreads blocked"
    if stats['gr_deferred']: body += f" | GR deferred: {stats['gr_deferred']}"
    if stats['aborted_ratelimit']: body += " | ⚠️ ABORTED (Rate Limit)"
    for s_, why in SOURCE_DOWN.items(): body += f" | ⚠️ {s_.capitalize()} off: {why}"
    if NEW_VOLUMES: body += f" | 📚 New volumes of your series: {', '.join(NEW_VOLUMES[:5])}{' …' if len(NEW_VOLUMES) > 5 else ''}"
    if DRY_RUN: body += " | DRY RUN"
    if error: body = error.replace("'", "")
    
    try:
        with open(ENV_OUTPUT_FILE, 'w', encoding='utf-8') as f:
            f.write(f"ABS_SUBJECT='{sub}'\nABS_ICON='{icon}'\nABS_HEADER='{head}'\nABS_DURATION='{dur}'\nABS_REPORT_BODY='{body}'\nABS_LOG_FILE='{os.path.basename(log_file)}'\n")
    except Exception: pass

def safe_float(v): return float(str(v).replace(',', '.')) if v else 0.0

def is_valid_rating(v):
    try:
        val = safe_float(v)
        return 0.1 <= val <= 5.0
    except Exception: return False

def clean_title(t): return RE_CLEAN_TITLE.sub('', t).split(':')[0].split(' - ')[0].strip() if t else ""

def clean_title_sim(a, b):
    """title_similarity of the clean heads - F209 (parallel review round 2): two titles with the SAME series prefix and different rest
    ('Mistborn: The Well of Ascension' / 'Mistborn: The Hero of Ages') shrank to 'Mistborn' and matched 1.0 - then the heads say nothing."""
    ha, hb = clean_title(a or ''), clean_title(b or '')
    if ':' in (a or '') and ':' in (b or '') and normalize_title_text(ha) == normalize_title_text(hb):
        ta_, tb_ = normalize_title_text((a or '').split(':', 1)[1]), normalize_title_text((b or '').split(':', 1)[1])
        if len(ta_) >= 3 and len(tb_) >= 3 and difflib.SequenceMatcher(None, ta_, tb_).ratio() < 0.6: return 0.0
    return title_similarity(ha, hb)

def normalize_title_text(t):
    if not t: return ""
    t = unicodedata.normalize('NFC', str(t))  # code loop 2026-11-30 (F92): 'Gefa\u0308hrten' (decomposed umlaut, file tags / macOS names) == 'Gefährten'
    t = RE_CLEAN_TITLE.sub(' ', t)
    t = t.lower().replace('_', ' ')  # new-books test 2026-11-16: 'overlord_vol_3' (file name) - '_' is a word character for \w
    t = re.sub(r"[^\w\s]", ' ', t)  # all punctuation (commas, apostrophes, colons ...)
    for word, digit in NUMBER_MAP.items():
        t = re.sub(r'\b' + word + r'\b', digit, t)
    t = RE_NOISE.sub('', t)
    return re.sub(r'\s+', ' ', t).strip()

def moon_rating(v, syms=None):
    full_s, half_s, empty_s = syms or RATING_SYMBOL_SETS.get(RATING_ICONS, RATING_SYMBOL_SETS['moons'])
    try: v = min(5.0, max(0.0, safe_float(v)))  # code loop 2026-12-01 (F115): -1 gave six symbols, 'x' raised - always 5 places
    except ValueError: v = 0.0
    if v == 0: return empty_s * 5
    full, decimal = int(v), v - int(v)
    if decimal >= 0.75:
        full += 1
        half = 0
    elif decimal >= 0.25:
        half = 1
    else:
        half = 0
    full = min(full, 5); half = half if full < 5 else 0
    return full_s * full + half_s * half + empty_s * (5 - full - half)

def parse_release_year(rel_date):
    """Extract a 4-digit year from Audible dates like 'YYYY-MM-DD', 'MM-DD-YYYY' or 'MM-DD-YY'."""
    if not rel_date: return None
    parts = re.split(r'[-./]', str(rel_date).strip())
    if len(parts[0]) == 4 and parts[0].isdigit(): year = parts[0]
    elif parts[-1].isdigit() and len(parts[-1]) == 4: year = parts[-1]
    elif parts[-1].isdigit() and len(parts[-1]) == 2:
        yy = int(parts[-1])
        # Pivot: years up to the current year's two digits are 20xx, everything above is 19xx
        year = str((2000 if yy <= datetime.now().year % 100 + 2 else 1900) + yy)  # F173: pre-orders ('-27' in 2026) are 20xx, like the +2 window below
    else: return None
    return year if 1900 <= int(year) <= datetime.now().year + 2 else None

def normalize_isbn(v):
    """Return a cleaned ISBN-10/13 or None (rejects ASINs and garbage)."""
    if not v: return None
    c = re.sub(r'[\s-]', '', str(v)).upper()
    if re.fullmatch(r'\d{13}', c) and c.startswith(('978', '979')): return c
    if re.fullmatch(r'\d{9}[\dX]', c): return c
    return None

def isbn_checksum_ok(c):
    """True for a valid ISBN-10 or ISBN-13 (cleaned string)."""
    if not c: return False
    if len(c) == 13 and c.isdigit(): return (10 - sum(int(d) * (1 if i % 2 == 0 else 3) for i, d in enumerate(c[:12])) % 10) % 10 == int(c[12])
    if len(c) == 10 and re.fullmatch(r'\d{9}[\dX]', c): return sum((10 - i) * (10 if d == 'X' else int(d)) for i, d in enumerate(c)) % 11 == 0
    return False

def isbn_bad_reason(v):
    """Why an ABS ISBN value is provably wrong (None = looks fine or empty). An ASIN or a number with a wrong check digit is no ISBN."""
    if not v or not str(v).strip(): return None
    raw = re.sub(r'[\s-]', '', str(v)).upper()
    if re.fullmatch(r'B0[A-Z0-9]{8}', raw): return 'value is an ASIN, not an ISBN'
    c = normalize_isbn(raw)
    if not c: return 'not a valid ISBN format'
    if not isbn_checksum_ok(c): return 'check digit is wrong'
    return None

RE_DUP_TITLE = re.compile(r'^\s*(.+?)\s*:\s*\1\s*(?::\s*(.+))?$', re.IGNORECASE)
# 'The Book of the New Sun 05 The Urth of the New Sun': number directly between two names, separated by spaces only.
# 'Casual Farming 3: A Slow Living LitRPG' / 'ANIMA, Vol. 4: Light Novel' (colon after the number) are normal titles.
RE_SERIES_PREFIX = re.compile(r'^\s*(.{4,}?)\s+(0\d{1,2}(?:-\d{1,2}|\.\d{1,2})?)\s+([^:].{2,})$')  # zero-padded like file names ('05'); the series name itself may contain a colon ('Carl Weber\'s Kingpins: Queens 02 Kingdom')

RE_LEADING_NUM = re.compile(r'^\s*(0\d{1,2})\s*[-.:]?\s+(.{3,})$')  # '01 Nightside the Long Sun' (zero-padded only)

def series_tail_head(title, abs_series, aud_title):
    """'X: <one of the book's series names>' whose head X starts like Audible's title (same recording) -> X, else None."""
    n = lambda x: normalize_title_text(x or '')
    for sn in abs_series or []:
        if sn and ':' in (title or '') and n(title).endswith(' ' + n(sn)) and re.search(r'(?i):\s*' + re.escape(sn.strip()) + r'\s*$', title):
            head = re.sub(r'(?i)\s*:\s*' + re.escape(sn.strip()) + r'\s*$', '', title).strip()
            if head and n(head) != n(title) and (n(head) + ' ').startswith(n(aud_title) + ' ') or n(aud_title).startswith(n(head) + ' ') and head:
                return head
    return None

_GENERIC557 = frozenset({'series', 'saga', 'trilogy', 'chronicles', 'chronicle', 'cycle', 'book', 'books', 'legends', 'legend', 'novel',
                         'novels', 'tales', 'universe', 'world', 'sequence', 'quartet', 'duology', 'collection', 'of', 'and', 'in'})

def _name_part557(part, name):
    """F557: 'part' is whole words, in order, of the series name 'name' ('Prydain' of 'The Prydain Chronicles', 'The Thrawn Trilogy' /
    'Star Wars' of 'Star Wars - The Thrawn Trilogy - Legends') with at least one word that is no generic series word."""
    from abs_series import _lbl_words
    p, w = _lbl_words(part), _lbl_words(name)
    return bool(p and w) and f" {p} " in f" {w} " and any(len(x) >= 3 and x not in _GENERIC557 for x in p.split())

def _part_label557(t, series):
    """F557: the text is a label 'name part + Book/Volume/Part N' (or '#N') with the own number of the series it is part of -> that series."""
    from abs_series import _label_text as _lt
    m = re.match(r'(?i)^\s*(.+?)(?:,?\s+(?:books?|volume|vol\.|part|band|teil)\s+|\s*#\s*)(\d+(?:\.\d+)?)\s*$', _lt(t or ''))
    if not m: return None
    return next((x for x in series or [] if str(x.get('sequence') or '').strip() and strip_lead0(str(x.get('sequence')).strip()) == strip_lead0(m.group(2))
                 and _name_part557(m.group(1), x.get('name'))), None)

def _sl557(t, series):
    """F557: '<series name> <own number>' without a label word ('Of Blood and Bone 2') - only after ':' / ' - ' in a title."""
    from abs_series import series_label as _sl
    return bool(_sl(t, series))

def unpad_title_number(title, series):
    """F560 (user 2026-12-06, field loop titles): a zero-padded file-name number after a volume word ('Ishura, Vol. 05', 'The Rising of the
    Shield Hero Volume 08') -> 'Vol. 5' / 'Volume 8' - only when it is the book's own series number (years, '007' without a volume word stay)."""
    own = {float(q) for x in series or [] if re.fullmatch(r'\d+(?:\.\d+)?', q := str(x.get('sequence') or '').strip())}
    return re.sub(r'(?i)(\b(?:vol\.|volume|book|band|teil|part)\s+|#\s*)0+(\d{1,3}(?:\.\d+)?)\b(?![.,]\d)',
                  lambda m: m.group(1) + m.group(2) if float(m.group(2)) in own else m.group(0), title or '')

def label_title_volume(title, series, aud_title, subtitle=None):
    """F559 (user 2026-12-06, field loop titles): the title is only an own series label ('Chrysalis 6', '12 Miles Below II', 'X, Vol. 3') and
    Audible's title of the recording is that label + ': ' + the volume's own name ('Chrysalis 6: Antvance into the Unknown') -> the name.
    Not a genre tagline / format label / series label / marketing line, not the subtitle the book has already. None = no such case."""
    from abs_series import series_label as _sl, _label_text as _lt, _roman as _rn, _subtitle_label as _sbl, marketing_subtitle as _mks
    n = lambda x: normalize_title_text(x or '')

    def num(t):
        t = (t or '').strip()
        if rm_ := re.match(r'^(.*\S)\s+([IVXL]{1,6})$', t): t = f"{rm_.group(1)} {_rn(rm_.group(2))}"
        lb_ = _sl(_lt(t), series or [])
        return float(lb_[1]) if lb_ else None
    if not (title and aud_title) or num(title) is None or not (m := re.match(r'^(.+?)\s*:\s+(.+)$', aud_title.strip())): return None
    v = m.group(2).strip()
    if n(m.group(1)) != n(title) or ':' in v or len(n(v)) < 3 or _sbl(v, series or []) or _mks(v) or RE_GENERIC_SUBTITLE.fullmatch(v) \
            or n(v) == n(subtitle) or re.search(r'\d', v) \
            or re.search(r'(?i)\b(?:light novel|unabridged|ungek(?:ü|ue)rzt|audiobook|h(?:ö|oe)rbuch|edition|novel(?:la)?|litrpg|gamelit)\b', v) \
            or re.match(r'(?i)^an?\s.*\b(?:fantasy|sci-?fi|adventure|saga|thriller|epic|progression|cultivation|isekai|xianxia|wuxia|romance|series)\b', v):
        return None
    return v

def label_title_siblings(lib_id, key, series):
    """F559: the series' OTHER library volumes are mostly (>= half, at least one) titled with the bare label too ('Sword Art Online 6' ...
    with the arc as subtitle) - the library's form for that series: kept."""
    from abs_series import _label_text as _lt, _roman as _rn, _same_series_name as _ssn
    books = {}
    for x in series or []:
        nm = str((x or {}).get('name') or '').strip()
        for b in SERIES_BOOKS.get((lib_id, nm.lower())) or [] if nm else []:
            if b.get('key') != key and (t := str(b.get('title') or '').strip()): books[b.get('key')] = t

    def bare(t):
        if rm_ := re.match(r'^(.*\S)\s+([IVXL]{1,6})$', t): t = f"{rm_.group(1)} {_rn(rm_.group(2))}"
        m = re.match(r'(?i)^\s*(.+?)(?:[,:]?\s+(?:books?|volume|vol\.|band|teil|part)\s+|\s*#\s*|\s+)\d+(?:\.\d+)?\s*$', _lt(t))
        return bool(m) and any(_ssn(m.group(1), x.get('name')) for x in series or [] if x.get('name'))
    lb = [t for t in books.values() if bare(t)]
    return bool(lb) and len(lb) * 2 >= len(books)

def volume_name_series563(lib_id, key, series):
    """F563 (user 2026-12-06, field loop titles round 2): another library volume of one of the book's series carries only the volume name
    of Audible's '<label N>: <name>' title (F559: '12 Miles Below II: A House Reborn' -> 'A House Reborn') - such a series takes only the
    volume name for ALL its volumes (12 Miles Below VI / VII, Crijik 4, Chrysalis 4). Series of uniform 'Hell Divers IX: Radioactive' stay."""
    n = lambda x: normalize_title_text(x or '')
    for x in series or []:
        nm = str((x or {}).get('name') or '').strip()
        for b in SERIES_BOOKS.get((lib_id, nm.lower())) or [] if nm else []:
            at = str((((SOURCE_STATE.get(b.get('key')) or {}).get('aud')) or {}).get('title_raw') or '').strip()
            if b.get('key') == key or not at or not (m := re.match(r'^(.+?)\s*:\s+(.+)$', at)): continue
            if n(b.get('title')) == n(m.group(2)) and n(label_title_volume(m.group(1), [{'name': nm, 'sequence': b.get('num')}], at)) == n(b.get('title')): return True
    return False

def label_prefix_volume563(title, subtitle, series, aud_title, aud_sub):
    """F563: the title of a volume of such a series without the label -> (title, subtitle) or None. 'Mark of the Crijik 4: The Burning
    Lake' -> 'The Burning Lake'; the bare label + the name in the subtitle, as Audible has it ('Chrysalis 4' + 'Between a Rock and a
    Carapace: A LitRPG Adventure') -> the name + the tagline as subtitle. The name passes F559's checks (no tagline / label / digit)."""
    n = lambda x: normalize_title_text(x or '')
    t, s = (title or '').strip(), (subtitle or '').strip()
    if (m := re.match(r'^(.+?)\s*:\s+(.+)$', t)) and (v := label_title_volume(m.group(1), series, t, s)): return v, s
    if s and (n(aud_title) == n(t) or n(aud_sub) == n(s)):
        nm_, tag_ = (re.split(r'\s*:\s+', s, maxsplit=1) + [''])[:2]
        if (v := label_title_volume(t, series, f"{t}: {nm_}")) and (not tag_ or re.match(r'(?i)^an?\s', tag_)): return v, tag_.strip()
    return None

def label_title_sub571(sub, title, series):
    """F571 (field loop titles round 3): the subtitle is only a bare label with the book's own number + the title itself ('Book 11 - The
    Titan of Baleros' on The Wandering Inn #11 'The Titan of Baleros') - it says nothing the title and the series field do not say."""
    from abs_series import _own_number as _on571
    m = re.match(r'(?i)^(?:books?|volume|vol\.|part)\s+(\d+(?:\.\d+)?)\s*(?::|[-–])\s+(.+)$', (sub or '').strip())
    return bool(m and normalize_title_text(title) and normalize_title_text(m.group(2)) == normalize_title_text(title) and _on571(m.group(1), series or []))

_GENERIC574 = re.compile(r"(?i)^(?:mission|final|finale|prequel|sequel|origins?|beginnings?|prologue|epilogue|novel|novella|book|volume|part|"
                         r"extras?|bonus|special|companion|compendium|omnibus|collection|anthology|stories|tales|the end)$")


def own_prefix_title574(title, series):
    """F574 (user 2026-12-07, field loop titles round 4; reverses F466's sibling keep): the title is one of the book's OWN series names
    (the FULL name, normalized - also an Audible series name of the same product; a reading-order note in brackets is no part of it)
    + ': ' + the volume's own name ('A Thousand Li: The Third Cut', 'Lockwood & Co.: The Hollow Boy', 'Syl: Nucleus') -> only the name,
    for every volume of such a series. None: a franchise prefix that is not the full own name ('Star Wars: Dark Force Rising' in 'Star
    Wars - The Thrawn Trilogy - Legends'), volumes without an own name ('Black Summoner: Volume 1', 'Azarinth Healer: Book One', ', Vol.
    N'), packs / collections ("Publisher's Pack", 'The Complete Series'), a tagline, a digit, or an empty / one-word generic rest
    ('Mission' of 'Mission: Apollo 13', 'Dragon Heart: Final')."""
    from abs_series import series_key as _sk, _subtitle_label as _sbl, series_tagline558 as _st558, marketing_subtitle as _mks, _GENRE567
    k = lambda x: re.sub(r's\b', '', _sk(fold_accents(x or '').replace('’', "'").replace("'", '')))
    names = {k(re.sub(r'(?i)\s*[(\[][^()\[\]]*\border\b[^()\[\]]*[)\]]\s*$', '', str(x.get('name') or ''))) for x in series or [] if isinstance(x, dict) and x.get('name')}
    names.discard('')
    t = (title or '').strip()
    for m in re.finditer(r'\s*:\s+', t):
        h, rest = t[:m.start()].strip(), t[m.end():].strip()
        if not h or k(h) not in names: continue
        # regress 2026-12-07 ('Die Queen: Elizabeth II. - Als Monarchin ... - Romanbiografie'): a rest that is itself split by ':' / ' - '
        # is no plain volume name (every volume starts 'Elizabeth II. - ') - the title stays
        # F592 (confirmation round 8): a name + its bracketed expansion ('EvP: (Environment vs. Player)') is one volume name
        rest_ = re.sub(r'^([^:()]+):\s+\(([^()]+)\)$', r'\1 (\2)', rest)
        if len(normalize_title_text(rest)) < 3 or re.search(r'\d|:|\s[-–]\s', rest_) or _GENERIC574.fullmatch(rest.strip(' .!?')) \
                or re.search(r"(?i)\b(?:vol\.?|volumes?|books?|parts?|band|teil|publisher'?s pack|pack|bundle|box(?:ed)?\s*set|omnibus|collection|"
                             r"complete|anthology|series|edition|light novel)\b", rest) \
                or RE_GENERIC_SUBTITLE.fullmatch(rest) or _GENRE567.match(rest) or _mks(rest) or _sbl(rest, series or []) or _st558(rest, series or []) \
                or k(rest) in names:
            return None
        return rest
    return None


def aud_series_aliases592(lib_id, key, series, aud_sub):
    """F592 (confirmation round 8): Audible's own names for the book's series, read from Audible's subtitle labels with the volume's OWN
    number - this volume's and its library siblings' ('New Era Online: Life Reset, Book 2' on New Era Online #2 -> 'Life Reset'; 'Life Reset -
    Neo, Book 5' on #5 -> 'Life Reset - Neo'). '<own series>: <name>, Book N' gives <name>, a bare '<name>, Book N' its name; a label with
    another number (Drizzt's sub-series 'Paths of Darkness, Book 2' on #12) or a ':' head that is not the own series ('Forgotten Realms:
    The Sellswords, Book 1') gives none. -> [{'name': ...}] for own_prefix_title574 (a title prefix naming one of them is the own series)."""
    from abs_series import _same_series_name as _ssn, _own_number as _on
    def one(sub, ser):
        m = re.match(r'(?i)^(.+?),?\s+(?:books?|volume|vol\.?|part)\s+(\d+(?:\.\d+)?)\s*$', (sub or '').strip())
        if not m or not (own := _on(m.group(2), ser)): return None
        parts = re.split(r'\s*:\s+', m.group(1).strip())
        if len(parts) == 2 and _ssn(parts[0], own.get('name')): a = parts[1]
        elif len(parts) == 1: a = parts[0]
        else: return None
        return a if len(normalize_title_text(a)) >= 3 and not _ssn(a, own.get('name')) and not re.search(r'[()\[\]]', a) else None
    out = [one(aud_sub, series)]
    for x in series or []:
        nm = str((x or {}).get('name') or '').strip()
        for b in SERIES_BOOKS.get((lib_id, nm.lower())) or [] if nm else []:
            if b.get('key') != key and b.get('num'):
                out.append(one((((SOURCE_STATE.get(b.get('key')) or {}).get('aud')) or {}).get('subtitle_raw'), [{'name': nm, 'sequence': b.get('num')}]))
    return [{'name': a} for a in dict.fromkeys(a for a in out if a)]


_EDITION580 = re.compile(r"(?i)\s*[(\[](?:(?:narrated|read|performed) by\s[^()\[\]]+|full[- ]?cast(?:\s+(?:editions?|recording|production|dramati[sz]ation))?|"
                         r"dramati[sz]ed(?:\s+(?:adaptation|edition|version|recording|production))?|unabridged|ungek(?:ü|ue)rzt|binaural|"
                         r"(?:[\w.&'’-]+\s+){0,2}tie-?in(?:\s+edition)?)[)\]]\s*$")


# F580b (field loop titles round 6): the tie-in marker WITHOUT brackets at the end ('Artemis Fowl Movie Tie-In Edition'); F591 (confirmation
# round 6): also 'Omnibus / Special / (10th) Anniversary Edition' ('Shift Omnibus Edition' -> 'Shift') - only these edition words, so a title
# like 'Vainqueur the Dragon III: World Tour Edition' or 'Human Evolution, 2nd Edition' stays
_EDITION580B = re.compile(r"(?i)(?:\s*[-–:,]\s*|\s+)(?:(?:movie|film|tv|netflix|hbo|series)\s+tie-?in(?:\s+edition)?|tie-?in\s+edition|"
                          r"(?:omnibus|special|(?:(?:\d+(?:st|nd|rd|th)|tenth|twentieth|twenty-fifth|fiftieth)\s+)?anniversary)\s+edition)\s*$")


def title_edition580(title):
    """F580 (field loop titles round 5, confirmation round 2; reverses round 34's F408 revert): a narrator / edition marker in brackets at
    the END of the title - '(Narrated by Stephen Fry)', '(Full-Cast Edition)', '(Dramatized Adaptation)', '(Unabridged)', '(Binaural)',
    '(HBO Tie-in Edition)' -> the title without it (the series field keeps its edition name). Other brackets stay ('(Rewrite)', 'We Are
    Legion (We Are Bob)'), '(Abridged)' too. None = nothing to cut."""
    from abs_series import _NARR_TAIL599
    t = s_ = (title or '').strip()
    # F599 (field loop titles round 11): also ' - Gesprochen von Rufus Beck' / ' - Gelesen von X' / ' - Narrated by X' without brackets
    while (m := _EDITION580.search(s_) or _EDITION580B.search(s_) or _NARR_TAIL599.search(s_)) and s_[:m.start()].strip(): s_ = s_[:m.start()].strip()
    return s_ if s_ != t and len(normalize_title_text(s_)) >= 2 else None


def title_tagline579(title, series=None):
    """F579 (field loop titles round 5, confirmation round 2): a genre tagline in the TITLE - after ': ' / ' - ' or in brackets at the end
    ('Stars Awoken (A LitRPG Apocalypse)', 'The House Witch: A Humorous Romantic Fantasy', 'Axiom: A Divine Dungeon Series') -> (title,
    tagline); the tagline goes to the subtitle (the last title step; the caller checks the subtitle). abs_series._GENRE567 decides what a
    genre tagline is ('A Theonite War Story' is none). None = no tagline."""
    from abs_series import _GENRE567
    t = (title or '').strip()
    # F590 (confirmation round 6): an own-series label in brackets after the tagline ('System Origin: A LitRPG Adventure (System Universe
    # Book 9)') is no part of it - read without it
    t = own_label_bracket589(t, series) or t
    cands = [(m.group(1), m.group(2))] if (m := re.match(r'^(.*\S)\s*\(([^()]+)\)\s*$', t)) else []
    cands += [(t[:m.start()], t[m.end():]) for m in re.finditer(r'\s*:\s+|\s+[-–]\s+', t)]
    for head, tag in cands:
        head, tag = head.strip(' ,:-–'), tag.strip()
        if len(normalize_title_text(head)) < 2 or len(tag) > 60 or re.search(r'[:()\[\]]|\s[-–]\s', tag) or not _GENRE567.match(tag): continue
        return head, tag
    return None


def hero_prefix_title629(title, series, lib_id, key):
    """F629 (pre-embed check 2026-12-08, Percy Jackson and the Olympians): '<hero> and the <name>' ('Percy Jackson and the Lightning
    Thief') in a series named '<hero> and the <X>' -> only '<The name>', one title form per series - only when most (> half) of the series'
    other library volumes (2+) do not start with '<hero> and' AND Audible titles another library volume '<series name>: <its library
    title>' ('Percy Jackson and the Olympians: The Chalice of the Gods'). Harry Potter ('Harry Potter and the ...' on every volume, series
    'Harry Potter') stays. The rest passes F574's checks. None = nothing to cut."""
    n = lambda x: normalize_title_text(x or '')
    t = (title or '').strip()
    m = re.match(r'(?i)^(\S.*?\s+and\s+)(the\s+\S.*)$', t)
    if not m or len(m.group(1).split()) < 3: return None
    head, rest = m.group(1), m.group(2)[:1].upper() + m.group(2)[1:]
    for x in series or []:
        nm = str((x or {}).get('name') or '').strip()
        if not nm or not nm.lower().startswith((head + 'the ').lower()) or n(nm) == n(t) or own_prefix_title574(f"{nm}: {rest}", [x]) != rest: continue
        sib = [b for b in SERIES_BOOKS.get((lib_id, nm.lower())) or [] if b.get('key') != key and str(b.get('title') or '').strip()]
        if len(sib) < 2 or sum(1 for b in sib if str(b['title']).strip().lower().startswith(head.lower())) * 2 >= len(sib): continue
        for b in sib:
            at = str((((SOURCE_STATE.get(b.get('key')) or {}).get('aud')) or {}).get('title_raw') or '').strip()
            if (ma := re.match(r'(?i)^' + re.escape(nm) + r'\s*:\s+(.+)$', at)) and n(b['title']) and n(ma.group(1)) == n(b['title']): return rest
    return None


def own_part_prefix582(title, series, lib_id, key):
    """F582 (field loop titles round 6, user 2026-12-07: volume name only): the own series' name in front of the volume's name where F574
    does not see it -> only the name. (a) A ':'-part of the own series name (2+ words) + ': ' ('Fate of the Jedi: Omen' on 'Star Wars: Fate
    of the Jedi', 'Ciaphas Cain: Death or Glory' on 'Ciaphas Cain: Warhammer 40,000') when most of the series' other library volumes (2+)
    do not start with it - franchise prefixes the series carries ('Star Wars: ...' volumes) stay. (b) The FULL name without ':' ('Lockwood
    & Co. The Creeping Shadow') only when another library volume of the series is Audible's '<that name> <its title>' already titled bare
    ('The Screaming Staircase') - 'Dune Messiah' stays. The rest passes F574's checks. None = nothing to cut."""
    from abs_series import series_key as _sk
    k = lambda x: re.sub(r's\b', '', _sk(fold_accents(x or '').replace('’', "'").replace("'", '')))
    n = lambda x: normalize_title_text(x or '')
    t = (title or '').strip()
    for x in series or []:
        nm = re.sub(r'(?i)\s*[(\[][^()\[\]]*\border\b[^()\[\]]*[)\]]\s*$', '', str((x or {}).get('name') or '')).strip()
        if not nm: continue
        sib = [b for b in SERIES_BOOKS.get((lib_id, str(x.get('name')).strip().lower())) or [] if b.get('key') != key and str(b.get('title') or '').strip()]
        parts = [p for p in re.split(r'\s*:\s+', nm) if len(p.split()) >= 2]
        for m in re.finditer(r'\s*:\s+', t):
            h, rest = t[:m.start()].strip(), t[m.end():].strip()
            if len(parts) < 2 or k(h) == k(nm) or not any(k(h) == k(p) for p in parts) or own_prefix_title574(f"{nm}: {rest}", [x]) != rest: continue
            if len(sib) >= 2 and sum(1 for b in sib if n(b['title']).startswith(n(h))) * 2 < len(sib): return rest
        for m in re.finditer(r'\s+', t):
            h, rest = t[:m.start()].strip(), t[m.end():].strip()
            if not rest[:1].isupper() or k(h) != k(nm) or own_prefix_title574(f"{nm}: {rest}", [x]) != rest: continue
            for b in sib:
                at = str((((SOURCE_STATE.get(b.get('key')) or {}).get('aud')) or {}).get('title_raw') or '').strip()
                if at and n(b['title']) and n(at) == n(f"{h} {b['title']}") and not n(b['title']).startswith(n(h)): return rest
    return None


def _tag_norm595(x):
    """F595: a genre tagline compared without its leading article ('Slow Living LitRPG' = 'A Slow Living LitRPG')."""
    return re.sub(r'^(?:an?|the)\s+', '', normalize_title_text(x or ''))


def tagline_siblings586(lib_id, key, series, tag):
    """F586 (field loop titles round 6): the series' OTHER library volumes (2+) mostly (>= half) carry this genre tagline as subtitle (The
    Primal Hunter 1-4, 8-14 'A LitRPG Adventure') - an empty subtitle takes Audible's same tagline (Primal Hunter 7 / 15)."""
    n = lambda x: _tag_norm595(x)  # F595: 'Slow Living LitRPG' = 'A Slow Living LitRPG'
    books = {}
    for x in series or []:
        nm = str((x or {}).get('name') or '').strip()
        for b in SERIES_BOOKS.get((lib_id, nm.lower())) or [] if nm else []:
            if b.get('key') != key: books[b.get('key')] = b
    return len(books) >= 2 and bool(n(tag)) and sum(1 for b in books.values() if n(b.get('subtitle')) == n(tag)) * 2 >= len(books)


def own_label_bracket589(text, series):
    """F589 / F590 (confirmation round 6): the text without an own-series label in brackets at its end - 'A LitRPG Fantasy Series (The
    Ten Realms, Book 6)' -> 'A LitRPG Fantasy Series', 'System Origin: A LitRPG Adventure (System Universe Book 9)' -> '... Adventure';
    also the bare name or name + number ('(The Fantasy World of Nordan)', '(Book of the Dead 5)'). Any number (the label names the series,
    not this volume's place). None = no such bracket."""
    from abs_series import _same_series_name as _ssn
    t = (text or '').strip()
    m = re.match(r'^(.*\S)\s*\(([^()]+)\)\s*$', t)
    if not m or not series: return None
    lm = re.match(r'(?i)^(.+?)(?:(?:[,:]?\s+(?:books?|volume|vol\.?|part|bk\.?|band|teil)\s*|\s*#\s*)(?:\d+(?:\.\d+)?|[ivxlc]+|one|two|three|four|five|six|'
                  r'seven|eight|nine|ten|eleven|twelve)|,?\s+\d+(?:\.\d+)?)?\s*$', m.group(2).strip())
    if not lm or not any(_ssn(lm.group(1).strip(' ,'), str((x or {}).get('name') or '')) for x in series if (x or {}).get('name')):
        # F593 (confirmation round 8): a label word + the book's OWN number under another spelling of the name - its words (2+) all in the
        # series name, any order ('(Farmer Mage, Book 2)' on Battle Mage Farmer #2, Audible's own misspelling) - is the own label too;
        # another series' label ('(Another Saga Book 9)') stays
        from abs_series import _own_number as _on593
        w593 = lambda x: set(re.findall(r'[a-z0-9]+', fold_accents(x or '').lower())) - {'the', 'a', 'an', 'of', 'series', 'saga'}
        if not ((lo := re.match(r'(?i)^(.+?),?\s+(?:books?|volume|vol\.?|part|bk\.?|band|teil)\s+(\d+(?:\.\d+)?)$', m.group(2).strip()))
                and (own593 := _on593(lo.group(2), series)) and len(w593(lo.group(1))) >= 2 and w593(lo.group(1)) <= w593(own593.get('name'))):
            return None
    return m.group(1).strip()


def aud_genre_tagline589(title, aud_title, aud_sub, series, lang=None):
    """One volume's genre tagline on Audible (F586 / F589): its subtitle - an own-series label in brackets after it cut ('A Dungeon Core
    Novel (Dungeon Crafting, Book 5)') - or the tail of its title when the rest is the book's title ('The Primal Hunter 7 - A LitRPG
    Adventure', 'Dungeon Tour Guide 2: A LitRPG Adventure' + 'Dungeon Tour Guide, Book 2', F590 'System Origin: A LitRPG Adventure (System
    Universe Book 9)'). A genre phrase with 'Series' ('A LitRPG Fantasy Series') is a tagline; one that names the own series is none (the
    subtitle cleaner's F558 check). No digit / bracket, <= 60 chars, nothing the subtitle cleaner, the marketing check or the generic-
    subtitle drop would clear. None = none."""
    from abs_series import _GENRE567 as g, _MARKETING as mk, clean_series_label_subtitle as csl
    n = lambda x: normalize_title_text(x or '')
    sub = (aud_sub or '').strip()
    sub = own_label_bracket589(sub, series) or sub
    t_ = title_tagline579(aud_title or '', series) if not g.match(sub) else None
    a = t_[1] if t_ and n(t_[0]) == n(title) else sub
    # F595 (confirmation round 8): Audible's tagline without its article ('Slow Living LitRPG' on Sowing Season 1) is the series'
    # 'A Slow Living LitRPG' - genre_tagline586 writes it only in a spelling WITH the article (the form of the series' other volumes)
    ga = lambda x: g.match(x) or (re.match(r'[A-Z]', x) and not re.match(r'(?i)(?:an?|the)\s', x) and g.match(f"A {x}"))
    if not a or not ga(a) or re.search(r'\d|[()\[\]]', a) or len(a) > 60 or csl(a, series or [], lang) != a or mk.search(a) \
            or RE_GENERIC_SUBTITLE.fullmatch(a):
        return None
    return a


def series_aud_taglines589(lib_id, key, series, lang=None):
    """F589 (confirmation round 6): Audible carries a genre tagline (aud_genre_tagline589, its own per volume) on most (>= half) of the
    series' OTHER library volumes (2+) - Dungeon Tour Guide, Dungeon Crafting, Wraithwood Botanist, The Ten Realms: the series' form,
    although no library volume carries it yet (F586 needs the siblings' subtitles)."""
    books = {}
    for x in series or []:
        nm = str((x or {}).get('name') or '').strip()
        for b in SERIES_BOOKS.get((lib_id, nm.lower())) or [] if nm else []:
            if b.get('key') != key: books[b.get('key')] = b
    aud = lambda b: ((SOURCE_STATE.get(b.get('key')) or {}).get('aud')) or {}
    have = [b for b in books.values() if aud(b).get('title_raw')
            and aud_genre_tagline589(b.get('title'), aud(b).get('title_raw'), aud(b).get('subtitle_raw'), series, lang)]
    return len(books) >= 2 and len(have) * 2 >= len(books)


def sibling_tagline629(lib_id, key, series, title, aud_title, aud_sub, lang=None):
    """F629 (pre-embed check 2026-12-08, Battle Mage Farmer #6 'Preservation': Audible's subtitle only 'Battle Mage Farmer, Book 6', #1-5 and
    #7-9 'A Fantasy LitRPG Adventure'): Audible gives this volume NO tagline (subtitle empty or only an own-series label, its title = the
    book's title) while ALL the series' other library volumes (3+) carry one and the same genre tagline -> theirs. None = no such case."""
    from abs_series import _GENRE567 as g, clean_series_label_subtitle as csl, tagline_case609 as tc
    s = (aud_sub or '').strip()
    if (s and csl(s, series or [], lang)) or not normalize_title_text(title or '') or normalize_title_text(aud_title or '') != normalize_title_text(title or ''): return None
    books = {}
    for x in series or []:
        nm = str((x or {}).get('name') or '').strip()
        for b in SERIES_BOOKS.get((lib_id, nm.lower())) or [] if nm else []:
            if b.get('key') != key: books[b.get('key')] = b
    subs = [str(b.get('subtitle') or '').strip() for b in books.values()]
    if len(subs) < 3 or not all(subs) or len({_tag_norm595(x) for x in subs}) != 1: return None
    v = max(dict.fromkeys(subs), key=subs.count)
    if not g.match(v) or re.search(r'\d|[()\[\]]', v) or len(v) > 60: return None
    return tc(v)


def genre_tagline586(lib_id, key, series, title, aud_title, aud_sub, lang=None):
    """F586 decision, shared by the book step and the offline audit / impact tools (F588: the same inputs as a live run): Audible's genre
    tagline of this volume (aud_genre_tagline589) when the series' other volumes carry it (F586) or Audible has one on most of the series'
    other volumes (F589 - each volume takes its OWN Audible tagline: The Ten Realms 1-3 'A Military Portal Fantasy LitRPG Series', 5-10 'A
    LitRPG Fantasy Series'). The caller checks: empty subtitle, locks, same recording, lib_ok_. None = nothing to take."""
    a = aud_genre_tagline589(title, aud_title, aud_sub, series, lang)
    if not a and (s629 := sibling_tagline629(lib_id, key, series, title, aud_title, aud_sub, lang)): return s629  # F629: Audible has none for this volume
    if not a or not (tagline_siblings586(lib_id, key, series, a) or series_aud_taglines589(lib_id, key, series, lang)): return None
    # one spelling per series ('A litRPG Adventure' on Audible's Rogue Dungeon 1 / 2 / 5, 'A LitRPG Adventure' on 4; 'A LitRPG Fantasy
    # series' on Ten Realms 9 / 10): the series' library volumes' spelling (most of them), else the one with the most capitalized words
    n = _tag_norm595  # F595: one tagline with or without its article
    books = {}
    for x in series or []:
        nm = str((x or {}).get('name') or '').strip()
        for b in SERIES_BOOKS.get((lib_id, nm.lower())) or [] if nm else []:
            if b.get('key') != key: books[b.get('key')] = b
    lib_v = [str(b.get('subtitle')).strip() for b in books.values() if n(b.get('subtitle')) == n(a)]
    aud = lambda b: ((SOURCE_STATE.get(b.get('key')) or {}).get('aud')) or {}
    aud_v = [v for b in books.values() if aud(b).get('title_raw') and n(v := aud_genre_tagline589(
        b.get('title'), aud(b).get('title_raw'), aud(b).get('subtitle_raw'), series, lang) or '') == n(a)]
    caps = lambda v: sum(1 for w in re.findall(r"[\w'’-]+", v) if w[:1].isupper())
    from abs_series import _GENRE567 as _g595
    if lib_v: v_ = max(dict.fromkeys(lib_v), key=lambda v: (lib_v.count(v), caps(v)))
    else: v_ = max(dict.fromkeys([a] + aud_v), key=lambda v: (bool(_g595.match(v)), caps(v), v == a))
    from abs_series import tagline_case609 as _tc609  # F609: 'litRPG' / 'Gamelit' in the genre words' own spelling
    return _tc609(v_) if _g595.match(v_) else None  # F595: never the article-less spelling ('Slow Living LitRPG')


_SUBLBL594 = re.compile(r'(?i)^(.+?):\s+(.+?),\s+(Books?|Volume|Vol\.|Part)\s+(\d+|[IVX]{1,5})$')


def _aud_ser_part(aud_series, name):
    from abs_series import _same_series_name as _ssn
    return next((str(x.get('part') or '').strip() for x in aud_series or [] if isinstance(x, dict) and _ssn(str(x.get('name') or ''), name)), '')


def subseries_form594(lib_id, key, series, sub):
    """F594: the subtitle is a sub-series label in the form most (>= half, 2+) of the series' other library volumes carry ('Legend of
    Drizzt: Dark Elf Trilogy, Book 1' among Drizzt's '<Legend of Drizzt>: <sub-series>, Book N') -> the own series dict, else None. The
    F170 label drop keeps such a subtitle (it is the series' form, not a bare own label)."""
    from abs_series import _same_series_name as _ssn
    n = lambda x: normalize_title_text(x or '')
    m = _SUBLBL594.match((sub or '').strip())
    if not m: return None
    own = next((x for x in series or [] if _ssn(m.group(1), str(x.get('name') or '')) and str(x.get('sequence') or '').strip()), None)
    if not own or any(_ssn(m.group(2), str(x.get('name') or '')) for x in series or []): return None
    sib = [b for b in SERIES_BOOKS.get((lib_id, str(own['name']).strip().lower())) or [] if b.get('key') != key]
    form = [b for b in sib if (mb := _SUBLBL594.match(str(b.get('subtitle') or '').strip())) and n(mb.group(1)) == n(m.group(1))]
    return own if len(sib) >= 2 and len(form) * 2 >= len(sib) else None


def subseries_label594(lib_id, key, series, title, aud_title, aud_sub, aud_series):
    """F594 (confirmation round 8): an EMPTY subtitle takes the sub-series label Audible gives this volume - its subtitle, or the tail of its
    title the title step cut ('The Spine of the World: Legend of Drizzt: Paths of Darkness, Book 2' -> 'Legend of Drizzt: Paths of Darkness,
    Book 2'; Homeland 'Legend of Drizzt: Dark Elf Trilogy, Book 1') - when most (>= half, 2+) of the series' other library volumes carry a
    '<that own series>: <sub-series>, Book N' subtitle (Drizzt's form). The number style follows a library volume of the same sub-series
    ('Homecoming, Book I'). Identity: Audible files the product under the own series with the SAME number (no runtime check: the label
    names the work, Drizzt 2 / 3 keep theirs 30 min off). None = nothing to take."""
    from abs_series import _roman, clean_series_label_subtitle as csl, other_number_label570 as onl
    n = lambda x: normalize_title_text(x or '')
    cands = [(aud_sub or '').strip()]
    t = (aud_title or '').strip()
    cands += [t[m.end():].strip() for m in re.finditer(r'\s*:\s+', t) if n(t[:m.start()]) and n(t[:m.start()]) == n(title)]
    for c in cands:
        m = _SUBLBL594.match(c)
        if not m or not (own := subseries_form594(lib_id, key, series, c)): continue
        q, ap = str(own['sequence']).strip(), _aud_ser_part(aud_series, own['name'])
        if not re.fullmatch(r'\d+(?:\.\d+)?', q) or not re.fullmatch(r'\d+(?:\.\d+)?', ap) or float(q) != float(ap): continue
        sib = [b for b in SERIES_BOOKS.get((lib_id, str(own['name']).strip().lower())) or [] if b.get('key') != key]
        num = m.group(4)
        same = [mb for b in sib if (mb := _SUBLBL594.match(str(b.get('subtitle') or '').strip())) and n(mb.group(1)) == n(m.group(1)) and n(mb.group(2)) == n(m.group(2))]
        if same:  # the spelling + number style of the same sub-series in the library ('Homecoming, Book I')
            from abs_series import _number_text581 as _nt
            v = int(num) if num.isdigit() else _roman(num.upper())
            num = ((_nt(v, 'roman') or str(v)) if re.fullmatch(r'[IVX]{1,5}', same[0].group(4)) else str(v)) if v else num
            c = f"{same[0].group(1)}: {same[0].group(2)}, {same[0].group(3)} {num}"
        if csl(c, series or []) != c or onl(c, series or []): continue
        return c
    return None


def _lib_siblings(lib_id, key, series):
    """The other library volumes of the book's series (SERIES_BOOKS rows, one per book) -> [(series dict, row)]."""
    out, seen = [], set()
    for x in series or []:
        nm = str((x or {}).get('name') or '').strip()
        for b in SERIES_BOOKS.get((lib_id, nm.lower())) or [] if nm else []:
            if b.get('key') != key and b.get('key') not in seen: seen.add(b.get('key')); out.append((x, b))
    return out


def _real_subtitle(v, series):
    """F601 / F605: a volume's own name as a subtitle - no label, number, tagline, marketing / edition line or generic word."""
    from abs_series import clean_series_label_subtitle as csl, _GENRE567, marketing_subtitle as mks, _subtitle_label as sbl
    v = (v or '').strip()
    return bool(v) and len(normalize_title_text(v)) >= 3 and not re.search(r'\d|:|[()\[\]]|\s[-–]\s', v) and not re.match(r'(?i)^an?\s', v) \
        and not _GENRE567.match(v) and not mks(v) and not RE_GENERIC_SUBTITLE.fullmatch(v) and not sbl(v, series or []) and csl(v, series or []) == v \
        and not re.search(r"(?i)\b(?:edition|novel(?:la)?|noveli[sz]ation|official|movie|film|tie-?in|adaptation|drama|original|guide|companion|"
                          r"litrpg|gamelit|book|volume|vol\.?|part|series|saga|trilogy|collection|omnibus)\b"
                          r"|\b(?:world|universe)\s+of\b|^(?:from|in|set in)\s", v)  # 'From the World of the Iron Druid Chronicles' is a tagline


def series_name_title601(lib_id, key, series, title, sub):
    """F601 (field loop titles round 11): the title is only the own series' NAME and the volume's name stands in the subtitle (Infinity
    Blade 2 'Infinity Blade' + 'Redemption') while the series' other library volumes (1+) are all titled with their bare volume name
    ('Awakening') -> the subtitle becomes the title (the caller empties the subtitle). Series titled '<series>: Volume N' / '<series> N'
    (a sibling starting with the series name) stay. None = nothing to change."""
    t, v = (title or '').strip(), (sub or '').strip()
    if not t or not _real_subtitle(v, series): return None
    for x in series or []:
        nm = str((x or {}).get('name') or '').strip()
        if not nm or not re.fullmatch(r'\d+(?:\.\d+)?', str(x.get('sequence') or '').strip()) or normalize_title_text(nm) != normalize_title_text(t): continue
        sib = [b for b in SERIES_BOOKS.get((lib_id, nm.lower())) or [] if b.get('key') != key and normalize_title_text(b.get('title'))]
        from abs_series import _lbl_words as lw
        # a file-name number in front ('07 Alien: River of Pain') is no part of the title
        if sib and all(not lw(re.sub(r'^\s*\d{1,3}\s*[-.]?\s+', '', str(b.get('title') or ''))).startswith(lw(nm)) for b in sib): return v
    return None


def split_title605(lib_id, key, series, title, sub):
    """F605 (field loop titles round 11): 'Hollowpox: The Hunt for Morrigan Crow' (empty subtitle) where the series' other library volumes
    split such names ('Wundersmith' + 'The Calling of Morrigan Crow': a subtitle ending with the same 2 words) and none keeps '<name>:
    <subtitle>' in its title -> (name, subtitle).
    The head is no own series name (F574), no label; the rest is a real subtitle (no tagline / label / number). None = nothing to split."""
    from abs_series import _same_series_name as ssn, _subtitle_label as sbl
    t = (title or '').strip()
    if (sub or '').strip() or len(sp := list(re.finditer(r'\s*:\s+', t))) != 1: return None
    head, rest = t[:sp[0].start()].strip(), t[sp[0].end():].strip()
    if len(normalize_title_text(head)) < 3 or re.search(r'\d|[()\[\]]|\s[-–]\s', head) or sbl(head, series or []) or not _real_subtitle(rest, series) \
            or any(ssn(head, x.get('name')) or ssn(rest, x.get('name')) for x in series or [] if isinstance(x, dict) and x.get('name')):
        return None
    sib = [b for _, b in _lib_siblings(lib_id, key, [x for x in series or [] if re.fullmatch(r'\d+(?:\.\d+)?', str((x or {}).get('sequence') or '').strip())])]
    joined = [b for b in sib if re.search(r'\s*:\s+', str(b.get('title') or ''))]
    # the series' subtitle pattern: a split sibling's subtitle ends with the same 2 words ('The Calling of Morrigan Crow' / 'The Hunt for
    # Morrigan Crow') - 'Clariel: The Lost Abhorsen' beside 'Lirael' + 'Daughter of the Clayr' stays (subtitle loop 2026-11-15 kept it so)
    tail = normalize_title_text(rest).split()[-2:]
    split = [b for b in sib if _real_subtitle(b.get('subtitle'), series) and not joined.count(b)
             and len(tail) == 2 and len(' '.join(tail)) >= 6 and normalize_title_text(b.get('subtitle')).split()[-2:] == tail]
    return (head, rest) if split and not joined else None


def title_case606(lib_id, key, series, title):
    """F606 (field loop titles round 11): a label title '<own series name> <own number>' (digit or bare roman: 'A Practical Guide To Evil
    II') whose name differs from the series field only in letter case -> the series field's spelling, when at least as many of the series'
    other library volumes use that spelling as this one ('A Practical Guide to Evil I'). None = nothing to change."""
    from abs_series import _roman
    t = (title or '').strip()
    if not (m := re.match(r'^(.+?)\s+(\d+(?:\.\d+)?|[IVXL]{1,6})$', t)): return None
    num = float(m.group(2)) if m.group(2)[0].isdigit() else _roman(m.group(2))
    for x in series or []:
        nm, q = str((x or {}).get('name') or '').strip(), str((x or {}).get('sequence') or '').strip()
        if not nm or m.group(1) == nm or m.group(1).lower() != nm.lower() or not re.fullmatch(r'\d+(?:\.\d+)?', q) or float(q) != num: continue
        sib = [str(b.get('title') or '') for b in SERIES_BOOKS.get((lib_id, nm.lower())) or [] if b.get('key') != key]
        own_, var_ = sum(1 for b in sib if b.startswith(nm + ' ')), sum(1 for b in sib if b.startswith(m.group(1) + ' '))
        if own_ >= 1 and own_ >= var_: return f"{nm} {m.group(2)}"
    return None


_SUBLBL607 = re.compile(r'(?i)^([^:]+?),\s+(Books?|Volume|Vol\.|Part)\s+(\d+)$')


def subseries_label607(lib_id, key, series, aud_sub, aud_series):
    """F607 (field loop titles round 11): F594 for the bare sub-series label - an EMPTY subtitle takes Audible's '<sub-series>, Book N'
    (Thomas Covenant 8 'The Last Chronicles of Thomas Covenant, Book 2') when another library volume of the own series carries that
    sub-series' label (#9 'The Last Chronicles of Thomas Covenant, Book 3'). Identity like F594: Audible files the product under the
    sub-series with N and under the own ABS series with the book's number. The sub-series is none of the book's ABS series."""
    from abs_series import _same_series_name as ssn, clean_series_label_subtitle as csl
    n = lambda x: normalize_title_text(x or '')
    c = (aud_sub or '').strip()
    if not (m := _SUBLBL607.match(c)) or any(ssn(m.group(1), x.get('name')) for x in series or [] if isinstance(x, dict)): return None
    if _aud_ser_part(aud_series, m.group(1)) != m.group(3): return None
    for x in series or []:
        q, ap = str((x or {}).get('sequence') or '').strip(), _aud_ser_part(aud_series, str((x or {}).get('name') or ''))
        if not re.fullmatch(r'\d+(?:\.\d+)?', q) or not re.fullmatch(r'\d+(?:\.\d+)?', ap) or float(q) != float(ap): continue
        sib = [b for b in SERIES_BOOKS.get((lib_id, str(x['name']).strip().lower())) or [] if b.get('key') != key]
        if any((mb := _SUBLBL607.match(str(b.get('subtitle') or '').strip())) and n(mb.group(1)) == n(m.group(1)) and mb.group(3) != m.group(3) for b in sib) \
                and csl(c, series or []) == c:
            return c
    return None


def label_title597(lib_id, key, series, title, aud_title, aud_series):
    """F597 (confirmation round 8): the title is only the own series' NAME ('Vigor Mortis' #1) while Audible titles this volume with the
    series' label ('Vigor Mortis: Volume 1') and most (>= half, 2+) of the series' other library volumes carry that same label form
    ('Vigor Mortis: Volume 2' ...) -> Audible's label title (F581's one form per series). Identity: Audible files the product under the
    own series with the same number. None = nothing to change."""
    from abs_series import _same_series_name as _ssn, _label_form581 as lf
    n = lambda x: normalize_title_text(x or '')
    for x in series or []:
        q = str((x or {}).get('sequence') or '').strip()
        if not re.fullmatch(r'\d+(?:\.\d+)?', q) or not _ssn(title, str(x.get('name') or '')): continue
        lb = lf(aud_title or '', x)
        ap = _aud_ser_part(aud_series, x['name'])
        if not lb or not (aud_title or '').strip().startswith(lb[0]) or float(lb[1]) != float(q) or n(lb[0]) != n(title) or not re.fullmatch(r'\d+(?:\.\d+)?', ap) or float(ap) != float(q): continue
        sib = [b for b in SERIES_BOOKS.get((lib_id, str(x['name']).strip().lower())) or [] if b.get('key') != key]
        same = [b for b in sib if (lb_ := lf(str(b.get('title') or ''), {'name': x['name'], 'sequence': b.get('num')})) and (lb_[2], lb_[3]) == (lb[2], lb[3])]
        # the title's own spelling of the name + Audible's label as written ('Vigor Mortis' + ': Volume 1')
        if len(sib) >= 2 and len(same) * 2 >= len(sib): return title.strip() + (aud_title or '').strip()[len(lb[0]):]
    return None


def subtitle_siblings565(lib_id, key, series):
    """F565 (field loop titles round 2): the series' OTHER library volumes (2+) mostly (>= half) carry Audible's subtitle of their recording
    as subtitle (Overlord 2-16 'The Dark Warrior' ..., 86--EIGHTY-SIX 2-13) - the library's form for that series."""
    n = lambda x: normalize_title_text(x or '')
    books = {}
    for x in series or []:
        nm = str((x or {}).get('name') or '').strip()
        for b in SERIES_BOOKS.get((lib_id, nm.lower())) or [] if nm else []:
            if b.get('key') != key: books[b.get('key')] = b
    have = [b for b in books.values() if n(b.get('subtitle')) and n(b.get('subtitle')) == n((((SOURCE_STATE.get(b.get('key')) or {}).get('aud')) or {}).get('subtitle_raw'))]
    return len(books) >= 2 and len(have) * 2 >= len(books)

def title_series_tail(title, series, aud_title=None):
    """'Shaman's Crossing, Book One of the Soldier Son Trilogy' / 'X: Soldier Son Trilogy, Book 1' / 'X (Soldier Son Trilogy #1)' / 'X - Book 1 of the
    Soldier Son Trilogy': the title ends with one of the book's OWN series names + its own number -> the title without it, else None.
    Never when only the series name would be left ('Defiance of the Fall, Book 10', 'Mushoku Tensei: Jobless Reincarnation, Vol. 5')."""
    from abs_series import _subtitle_label as _sbl, _same_series_name as _ssn, own_alias_label561, series_tagline558, _SER_TAG558
    t = (title or '').strip()
    if not t or not series: return None
    n = lambda x: normalize_title_text(x or '')
    def ok_head(h):
        h = h.strip(' ,:-–—')
        if len(n(h)) < 3: return None
        for s_ in series:
            nm = str(s_.get('name') or '').strip()
            if nm and (_ssn(h, nm) or n(nm).startswith(n(h))): return None
        for s_ in series:  # 'Sojourn: Legend of Drizzt' (+ ': Dark Elf Trilogy, Book 3'): another own series name before the label goes too
            nm = str(s_.get('name') or '').strip()
            if nm and (m_ := re.match(r'^(.+?)\s*[:,]\s+(.+)$', h)) and _ssn(m_.group(2), nm) and len(n(m_.group(1))) >= 3: return m_.group(1).strip()
        return h
    # the label names the series ('Book 10' alone after 'Choose Your Enemies: Ciaphas Cain: Warhammer 40,000' would leave a half title)
    # F331 (parallel review round 7): 'Roar (Stormheart #1)' in 'The Stormheart Series' - the label names the series without 'The ... Series'
    from abs_series import series_key
    named = lambda x: any((len(n(s_.get('name'))) >= 3 and f" {n(s_.get('name'))} " in f" {n(x)} ")
                          or (len(series_key(s_.get('name') or '')) >= 4 and series_key(re.sub(r'[\s,#:.-]*(?:book |vol\.? |volume |no\.? )?[\d.]+\s*$', '', x, flags=re.I)) == series_key(s_.get('name') or ''))
                          for s_ in series)
    if (m := re.match(r'^(.+?)\s*\(([^()]+)\)\s*$', t)) and named(m.group(2)) and _sbl(m.group(2), series) and (h := ok_head(m.group(1))): return h
    for m in re.finditer(r'\s*[,:]\s+|\s+[-–—]\s+', t):
        tail = t[m.end():]
        # F485 (import 2026-12-06, 'Teresa: Everybody Loves Large Chests (Vol.5)' stayed, 'Mortimer: ..., Vol.6' was cut): the label's
        # number in brackets / without a space ('(Vol.5)', '(Vol. 5)', '(Book 5)', 'Vol.6') is the same label as ', Vol. 5'
        tail_f = re.sub(r'(?i)\b(vol\.|volume|book)\s*(?=\d)', r'\1 ', re.sub(r'(?i)\s*\(\s*((?:vol\.?|volume|book)\s*\d+(?:\.\d+)?)\s*\)\s*$', r', \1', tail))
        if tail and named(tail) and (_sbl(tail, series) or _sbl(tail_f, series)) and (h := ok_head(t[:m.start()])): return h
        # F569 (field loop titles round 2): the own label under another spelling of the series ('Dragonsong: Harper Hall Trilogy, Volume 1' on
        # Harper Hall of Pern #1) and the own series' tagline after ':' ('Antimatter Blues: A Mickey7 Novel') go like the own label
        if tail and (own_alias_label561(tail_f, series) or (m.group(0).strip() == ':' and _SER_TAG558.match(tail) and series_tagline558(tail, series))) \
                and (h := ok_head(t[:m.start()])): return h
        # F557 (import 2026-12-06): ': <series name> <own number>' without a label word ('A Time of Blood: Of Blood and Bone 2') and a
        # label naming a PART of the series name ('Star Wars: Dark Force Rising: The Thrawn Trilogy, Book 2' in 'Star Wars - The Thrawn
        # Trilogy - Legends' #2) are the same series label
        # F557 guard (field loop 2026-12-06): the bare form needs a head that is a title of its own - two words or more, or Audible's
        # title ('Mission: Apollo 13' in 'Apollo' #13 never becomes 'Mission')
        own_h557 = len(re.findall(r'[^\W_]+', t[:m.start()])) >= 2 or bool(aud_title and n(t[:m.start()]) == n(aud_title))
        if tail and ((m.group(0).strip() in (':', '-', '–') and named(tail) and _sl557(tail, series) and own_h557) or _part_label557(tail_f, series)) \
                and (h := ok_head(t[:m.start()])): return h
    # F557: the label in the MIDDLE, after a part of the same series name ('Star Wars: The Thrawn Trilogy, Book 3: The Last Command' ->
    # 'Star Wars: The Last Command'). 'Vol. N' (light-novel style) stays, and the rest must be a title - no format label / genre tagline
    # ('Neon Genesis Evangelion: ANIMA, Vol. 2: Light Novel')
    segs_ = re.split(r'\s*:\s+', t)
    for i_ in range(1, len(segs_) - 1):
        hd_, rest_ = ': '.join(segs_[:i_]), ': '.join(segs_[i_ + 1:])
        sx_ = None if re.search(r'(?i)\bvol(?:\.|ume)', segs_[i_]) else _part_label557(segs_[i_], series)
        if sx_ and _name_part557(hd_, sx_.get('name')) and len(n(rest_)) >= 3 and not _sbl(rest_, series) and ok_head(rest_) \
                and not re.search(r'(?i)\b(?:novel(?:la)?|litrpg|gamelit|edition|unabridged|ungek(?:ü|ue)rzt|audiobook|h(?:ö|oe)rbuch)\b', rest_) \
                and not re.match(r'(?i)^an?\s.*\b(?:fantasy|sci-?fi|adventure|saga|thriller|epic|progression|cultivation|isekai|xianxia|wuxia|romance)\b', rest_):
            return f"{hd_}: {rest_}"
    # F557 (import 2026-12-06, 'Prydain 03 - The Castle of Llyr' in 'The Prydain Chronicles' #3, Audible 'The Prydain Chronicles Book Three:
    # The Castle of Llyr'): a SHORT part of the series name + the own number in FRONT, the rest exactly Audible's title (without its own
    # label). The full series name in front stays ('Mark of the Crijik 4: The Burning Lake': F460 / F466 / F574 decide such prefixes)
    if aud_title and (m := re.match(r'^(?P<s>[^\d:]+?)\s+(?P<n>\d{1,3}(?:\.\d+)?)\s*(?::|\.|\s[-–])\s+(?P<t>.+)$', t)) \
            and any(strip_lead0(str(x.get('sequence') or '')) == strip_lead0(m.group('n')) and _name_part557(m.group('s'), x.get('name'))
                    and not _ssn(m.group('s'), x.get('name') or '') for x in series) \
            and n(m.group('t')) in {n(aud_title), n(title_series_tail(aud_title, series) or '')} and (h := ok_head(m.group('t'))): return h
    # audit 2026-11-28, user's open question (a) decided by his OK "so, wie die Metadaten sauberer werden": the OWN series name in FRONT
    # with the own number ('The Godling Chronicles: The Reborn King, Book 6', 'Lockwood & Co., Book Five: The Empty Grave') -> the title
    from abs_series import _same_series_name as _ssn2, _label_text as _lt2
    own_q = {strip_lead0(str(x.get('sequence'))) for x in series if x.get('sequence')}
    num_ok = lambda w: (mm := re.search(r'(\d+(?:\.\d+)?)\s*$', _lt2(f"Book {w}"))) and strip_lead0(mm.group(1)) in own_q
    for pat in (r'^(?P<s>.+?):\s+(?P<t>.+?),?\s+(?:Book|Band)\s+(?P<n>\w+)\s*$',
                r'^(?P<s>.+?):\s+(?P<t>.+?)\s*\((?:Book|Band|Part)\s+(?P<n>\w+)\)\s*$',  # 'His Dark Materials: The Golden Compass (Book 1)'
                r'^(?P<s>.+?),?\s+(?:Book|Band|Part)\s+(?P<n>\w+)\s*[:\-–]\s*(?P<t>.+)$',  # 'His Dark Materials Part 1: Northern Lights'
                r'^(?P<s>.+?),\s+(?:Book|Band)\s+(?P<n>[A-Za-z]+)\s+(?P<t>(?:The|A|An)\s.+)$',
                # F413 (shadow test 2026-12-03): the folder form with ' - ' ('Portal to Nova Roma - The Rhine, Book 3', 'His Dark Materials -
                # The Amber Spyglass (Book 3)') - after the ':' forms, so a title they cut keeps its result
                r'^(?P<s>.+?)\s+[-–]\s+(?P<t>.+?),?\s+(?:Book|Band)\s+(?P<n>\w+)\s*$',
                r'^(?P<s>.+?)\s+[-–]\s+(?P<t>.+?)\s*\((?:Book|Band|Part)\s+(?P<n>\w+)\)\s*$'):
        if (m := re.match(pat, t, re.I)) and num_ok(m.group('n')) and any(_ssn2(m.group('s'), str(x.get('name') or '')) for x in series) \
                and (h := ok_head(m.group('t'))) and not re.fullmatch(r'(?i)\W*(?:an?\s+)?(?:light\s+)?novel(?:la)?\W*', h):  # 'Vol.' = light-novel style: kept
            return h
    # audit 2026-11-28 ('The Skies of Pern: Dragonriders of Pern, Book 15', series 'Pern' #15, Audible 'The Skies of Pern'): a '<name>, Book N'
    # label with the book's OWN number after exactly Audible's title - the label's series name need not be the ABS one
    if aud_title and (m := re.match(r'^(.+?)\s*[:,]\s+(.{3,60}?),?\s+(?:Book|Volume|Vol\.|Band)\s+(\w+)\s*$', t, re.I)) \
            and normalize_title_text(m.group(1)) == normalize_title_text(aud_title):
        from abs_series import _label_text as _lt
        num = re.search(r'(\d+(?:\.\d+)?)\s*$', _lt(f"Book {m.group(3)}"))
        own = {strip_lead0(str(x.get('sequence'))) for x in series if x.get('sequence')}
        if num and strip_lead0(num.group(1)) in own and (h := ok_head(m.group(1))): return h
    # F413 (shadow test): the same label after ' - ' ('Dragon's Time - Dragonriders of Pern, Book 22' = Audible's 'Dragon's Time')
    if aud_title and (m := re.match(r'^(.+?)\s+[-–]\s+(.{3,60}?),?\s+(?:Book|Volume|Vol\.|Band)\s+(\w+)\s*$', t, re.I)) \
            and normalize_title_text(m.group(1)) == normalize_title_text(aud_title):
        from abs_series import _label_text as _lt4
        num = re.search(r'(\d+(?:\.\d+)?)\s*$', _lt4(f"Book {m.group(3)}"))
        if num and strip_lead0(num.group(1)) in own_q and (h := ok_head(m.group(1))): return h
    # F413 (shadow test): '(Book N)' / ', Book N' with the book's OWN number and no series name ('The Last Star (Book 3)', 'The Reborn King,
    # Book 6') - cut when the rest is exactly Audible's title, or Audible's title without its own series label ('The Godling Chronicles:
    # The Reborn King, Book 6'). 'Vol. N' (light-novel style) stays
    if aud_title and (m := re.match(r'^(.+?)(?:\s*\((?:Book|Band)\s+(\w+)\)|,\s+(?:Book|Band)\s+(\w+))\s*$', t, re.I)):
        from abs_series import _label_text as _lt5
        num = re.search(r'(\d+(?:\.\d+)?)\s*$', _lt5(f"Book {m.group(2) or m.group(3)}"))
        a_core = title_series_tail(aud_title, series) or aud_title
        if num and strip_lead0(num.group(1)) in own_q and normalize_title_text(m.group(1)) in {normalize_title_text(aud_title), normalize_title_text(a_core)} \
                and (h := ok_head(m.group(1))): return h
    return None

def glued_subtitle(title, abs_sub, aud_title, aud_sub, abs_series=None):
    """The ABS title is Audible's title + ': ' + Audible's subtitle (once or the subtitle twice) -> 'title' (title only) or 'subtitle' (title
    and the subtitle field: it is empty or names a series the book is not in - 'Moreta' had 'Victor of Tucson, Book 4'). Else None.
    The ABS subtitle must be Audible's, a foreign series label, or empty with the subtitle twice in the title: an own subtitle (or none:
    'Mistborn: The Final Empire' is a normal title) keeps the title as it is."""
    n = lambda x: normalize_title_text(x or '')
    parts_ = [x for x in re.split(r'\s*:\s*', title or '') if x]
    if aud_title and len(parts_) >= 3 and n(parts_[-1]) == n(parts_[-2]) and n(': '.join(parts_[:-1])) == n(aud_title) and n(aud_title) != n(title):
        return 'title'  # the same part twice at the end ('Defiance of the Fall 4: A LitRPG Adventure: A LitRPG Adventure'; Audible has no subtitle field)
    if abs_sub and aud_title and not aud_sub and n(aud_title) == n(title) and (m_ := re.match(r'^(.*\d)\s*:\s*(.+)$', title)) and n(m_.group(2)) == n(abs_sub):
        return 'title'  # run 2026-11-15: Audible glued it too ('Defiance of the Fall 4: A LitRPG Adventure' + that ABS subtitle) - volume number before the colon
    if not (title and aud_title and aud_sub) or n(aud_title) == n(title) or ':' not in title: return None
    if abs_sub and n(title) == n(f"{aud_title}: {abs_sub}"): return 'title'  # 'Casual Farming: Sowing Season, Book 1' + that subtitle
    if n(title) not in (n(f"{aud_title}: {aud_sub}"), n(f"{aud_title}: {aud_sub}: {aud_sub}")): return None
    if n(abs_sub) == n(aud_sub): return 'title'  # the subtitle is shown twice in ABS (title + subtitle field)
    if not abs_sub:
        if n(title) == n(f"{aud_title}: {aud_sub}: {aud_sub}"): return 'subtitle'
        # Audible's subtitle is only a series label of the book's own series ('Legend of the Arch Magus, Book 1, 2'): never part of the title
        m0 = re.match(r'^(.+?),?\s+(?:Books?|Volumes?|Vol\.|Band|Teil|Part)\s+[\d,\s&and-]+$', aud_sub.strip(), re.I)
        if m0 and any(title_similarity(m0.group(1), x) >= 0.85 for x in abs_series or [] if x): return 'subtitle'
        # loop 2026-11-30 (F71): Audible's title ends with the volume number ('The Saga of Tanya the Evil, Vol. 6' + 'Nil Admirari') - the part
        # after it is the volume's own subtitle, as in the split siblings (Vol. 1-3, 8-10); a format label ('Light Novel') is only cut off
        if re.search(r'(?i)(?:,\s*|\s)(?:vol\.|volume|book)\s*\d+(?:\.\d+)?$', aud_title.strip()):
            return 'title' if re.fullmatch(r'(?i)\s*\(?(?:light novel|novel|unabridged|ungek(?:ü|ue)rzt)\)?\s*', aud_sub) else 'subtitle'
        return None  # 'Mistborn: The Final Empire' alone is a normal title
    m = re.match(r'^(.+?),?\s+(?:Book|Volume|Vol\.|Band|Teil|Part)\s+\d+(?:\.\d+)?$', abs_sub.strip(), re.I)
    if m and not any(title_similarity(m.group(1), x) >= 0.85 for x in abs_series or [] if x) and title_similarity(m.group(1), aud_sub) < 0.85: return 'subtitle'
    return None

def parse_messy_title(t, abs_series_names=None):
    """Detect broken (file name style) titles.
    'Series 05 Title' -> title='Title', series='Series', sequence='5'
    'X: X: Subtitle'  -> title='X', subtitle='Subtitle'
    Returns None if the title looks normal."""
    if not t: return None
    if m := RE_DUP_TITLE.match(t):
        return {'title': m.group(1).strip(), 'subtitle': (m.group(2) or '').strip() or None, 'kind': 'duplicate'}
    if m := RE_SERIES_PREFIX.match(t):
        series, seq, rest = m.group(1).strip(' -:,'), m.group(2), m.group(3).strip()
        if re.search(r'(?i)\b(vol\.?|volume|book|band|teil|part|no\.?)$', series): return None  # 'X Vol. 4 Y' is a normal title
        # Guard against normal titles with numbers ("Catch 22 ..."): the series part needs at least 2 words
        is_abs_series = normalize_title_text(series) in {normalize_title_text(n) for n in abs_series_names or [] if n}  # the prefix IS the ABS series
        if (len(series.split()) >= 2 or re.fullmatch(r"0\d\.\d{1,2}", seq) or is_abs_series) and (len(rest.split()) >= 2 or (re.fullmatch(r"0\d", seq) and (len(rest) >= 5 or (is_abs_series and len(rest) >= 3)))):  # 'The Four Horsemen [Thalassa] 02 War'  # 'Prince of the Doomed City 01 Entranced'
            return {'title': rest, 'series': series, 'sequence': None if '-' in seq else str(float(seq)).rstrip('0').rstrip('.'), 'kind': 'series_prefix'}  # '01-3' = a range (omnibus): no single volume number
    if m := re.match(r'^\s*((?:19|20)\d\d)\s+-\s+(\S.{2,})$', t):  # '2019 - This Is How You Lose the Time War' (year from the file name)
        if len(m.group(2).strip()) >= 3: return {'title': m.group(2).strip(), 'kind': 'year_prefix'}  # 'Atlantic' or '1873' alone too (the search hit must still confirm)
    if m := re.match(r'^\s*\[(\d{1,3}(?:\.\d)?)\]\s*[-–.:]?\s*(\S.{2,})$', t):  # '[03] - Necropolis' (file-name number in brackets, 2026-11-25)
        return {'title': m.group(2).strip(), 'sequence': str(float(m.group(1))).rstrip('0').rstrip('.'), 'kind': 'number_prefix'}
    if m := RE_LEADING_NUM.match(t):
        rest_ = m.group(2).strip()
        if len(rest_.split()) >= 2 or (re.fullmatch(r'0[1-9]', m.group(1)) and len(rest_) >= 3):  # '03 Blutmale', '06 Rick' yes ('0N' = file-name prefix; the match still needs the full evidence), '007 Skyfall' no
            return {'title': rest_, 'sequence': str(int(m.group(1))), 'kind': 'number_prefix'}
    return None

RE_FILE_JUNK = re.compile(r'(?i)\[(?=[a-z]*\d)(?=\d*[a-z])[a-z0-9]{6,12}\]|[\[(]\s*(?:audiobook|h(?:ö|oe)rbuch|mp3|m4b|m4a|(?:un)?abridged|ungek(?:ü|ue)rzt|(?:19|20)\d\d|\d{2,3}\s?k(?:bps|b/s)?)\s*[\])]|\{[^}]*\}'
                          r'|\b\d{2,3}\s?k(?:bps|b/s)\b|\b(?:mp3|m4b|m4a)\b')

def strip_title_junk(title, people=(), keep_format=False):
    """A file-name style title without format junk ('[Audiobook] [2022]', '64kbps', 'mp3') and without the given people's names
    ('Red Rising - Tim Gerard Reynolds - 64kbps', 'He Who Fights with Monsters 7 Shirtaloon'). Returns (clean title, set of the people
    whose name was in it). New-books test 2026-11-16: the right Audible product was in the hit list and rejected for the title."""
    t = (title or '').replace('_', ' ') if ' ' not in (title or '').strip() else (title or '')
    t = RE_FILE_JUNK.sub(lambda m: m.group(0) if keep_format and re.search(r'(?i)abridged|ungek', m.group(0)) else ' ', t); hit = set()
    for name in sorted({str(x).strip() for x in people or () if x and len(str(x).strip()) >= 5}, key=len, reverse=True):
        t2 = re.sub(r'(?i)(?<![\w])' + re.escape(name) + r'(?![\w])', ' ', t)
        if t2 != t: hit.add(name); t = t2
    t = re.sub(r'\s+', ' ', t); t = re.sub(r'(?:\s*[-–—:,|]\s*)+$', '', t); t = re.sub(r'^(?:\s*[-–—:,|]\s*)+', '', t)
    t = re.sub(r'\s+[-–—|]\s+(?:[-–—|]\s+)+', ' - ', t)
    return t.strip(), hit

def title_sim_head(title, other):
    """F433 (shadow test 2026-12-03): a book folder title 'Dragon's Kin - Dragonriders of Pern, Book 16' is compared with its head before
    ' - ' too (the co-author checks wanted 0.9 on the raw title: Pern 16 / 19 / 22 lost Todd McCaffrey)."""
    s = title_similarity(title, other)
    if ' - ' in (title or '') and (head := title.split(' - ', 1)[0].strip()): s = max(s, title_similarity(head, other))
    return s

def title_similarity(a, b):
    na, nb = normalize_title_text(a), normalize_title_text(b)
    if not na or not nb: return 0.0
    score = difflib.SequenceMatcher(None, na, nb).ratio()
    if (len(na) > 3 and na in nb) or (len(nb) > 3 and nb in na): score += 0.15
    # One title fully contained in the other (e.g. 'From Percy Jackson - Camp Half-Blood Confidential: ...'
    # vs 'Camp Half-Blood Confidential'): strong signal if the shorter one has at least 3 words.
    short, long_ = sorted((na, nb), key=len)
    if len(short.split()) >= 3 and f" {short} " in f" {long_} ": score = max(score, 0.85)
    return score

def extract_volume(text, words=True):
    text = str(text or "")  # code loop 2026-11-30 (F91): None (a product without title) must not stop the book
    raw = set(RE_VOL.findall(text)) | ({m.group(1)} if (m := re.search(r'(?<![\d.])(\d+(?:\.\d+)?)$', text.strip())) else set())  # F298
    # F314 (parallel review round 6): roman numerals and number words after a volume word ('Part II', 'Book Five', 'Band drei'), a roman
    # numeral of 2+ letters at the end ('Unfettered II' vs 'Unfettered III' had no volume) - 'Generation X' / 'Malcolm X' stay titles
    # F319 (parallel review round 7): only when no digit volume - 'Vol. 11: Side Colors II' must stay {11} (one shared number passed every veto)
    if not raw and words: raw |= {str(n_) for w_ in RE_VOL_WORD.findall(text) if (n_ := _VOL_WORDS.get(w_.lower()) or roman_int(w_))}
    if not raw and words and (m := re.search(r'(?<=[a-z,] )(I{2,3}|IV|VI{0,3}|IX|XI{0,3}|XIV|XV|XVI{0,3}|XIX|XX)$', text.strip())) and len(m.group(1)) >= 2: raw.add(str(roman_int(m.group(1))))
    return {strip_lead0(x) for x in raw}  # 'Vol. 02' == 'Vol. 2'

_VOL_WORDS = {w: i for i, w in enumerate('one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen sixteen seventeen eighteen nineteen twenty'.split(), 1)}
_VOL_WORDS.update({w: i for i, w in enumerate('eins zwei drei vier fünf sechs sieben acht neun zehn'.split(), 1)})
RE_VOL_WORD = re.compile(r'(?i)\b(?:book|vol\.?|volume|part|band|teil|folge|tome|libro|tomo)\s+([a-zäöü]+)\b')

def roman_int(w):
    """'XIV' -> 14 (I..XX only), else None."""
    vals, w = {'I': 1, 'V': 5, 'X': 10}, str(w or '')
    if not w or not re.fullmatch(r'X{0,2}(IX|IV|V?I{0,3})', w) : return None
    n = sum(vals[c] for c in w) - 2 * sum(vals[a] for a, b in zip(w, w[1:]) if vals[a] < vals[b])
    return n if 1 <= n <= 20 else None

def volume_of(title, sub):
    """Volume numbers of an Audible product: title and subtitle separately (a number at the end of the SUBTITLE is not the volume)."""
    return extract_volume(title or '') | extract_volume(sub or '', words=False)  # F319: 'Side Colors II' / 'Part I' in a subtitle is no volume

def format_time(seconds):
    if seconds < 60: 
        return f"{int(seconds)}s"
    if seconds >= 3600:
        hours = int(seconds // 3600)
        minutes = int((seconds % 3600) // 60)
        return f"{hours}h {minutes}m"
    return f"{int(seconds // 60)}m {int(seconds % 60)}s"

NARR_PLACEHOLDERS = frozenset({'fullcast', 'afullcast', 'thefullcastfamily', 'various', 'variousnarrators', 'multiplenarrators', 'variousreaders',
                               'libraryofcongressrecording', 'unknown', 'unknownnarrator'})
# F430 (shadow test 2026-12-03): the CAST placeholders among them - 'Unknown' / 'Library of Congress recording' stand for ONE unnamed reader.
# A book folder '{Full Cast}' names a cast of more than 3 people (folder rename 2026-11-17)
NARR_CAST_PH = frozenset({'fullcast', 'afullcast', 'thefullcastfamily', 'various', 'variousnarrators', 'multiplenarrators', 'variousreaders'})

def narr_keys(names):
    """Comparable narrator keys; a joint credit counts per person too: 'Bridget & Jake Bordeaux' (Audible) = 'Bridget' + 'Jake Bordeaux'
    (book folder 'Bridget & Jake Bordeaux' split at '&', batch 93) - the full name AND its parts."""
    out = set()
    for n in names or []:
        if not n: continue
        k = name_key(n)
        # F297 (parallel review round 6): 'Full Cast' / 'Various' are no person - as narrator 'evidence' they vetoed the right product
        # (Sea of Tranquility, Gemina, Exhalation ... ABS 'Full Cast', Audible the cast's names) and matched two GraphicAudio products
        if k in NARR_PLACEHOLDERS: continue
        if k: out.add(k)
        parts = re.split(r'\s+(?:&|and|und)\s+', n)
        if len(parts) > 1: out |= {name_key(x) for x in parts if len(x.strip()) >= 3}
    return out

_FOLD_EXTRA = str.maketrans({'ø': 'o', 'Ø': 'O', 'ł': 'l', 'Ł': 'L', 'ß': 'ss', 'æ': 'ae', 'Æ': 'Ae', 'œ': 'oe', 'Œ': 'Oe', 'đ': 'd', 'Đ': 'D', 'þ': 'th', 'Þ': 'Th'})  # F208 (parallel review round 2): 'Jo Nesbo' != 'Jo Nesbø' before


def fold_accents(s):
    """'Kurmaić' -> 'Kurmaic' so that spelling without diacritics still matches."""
    return "".join(c for c in unicodedata.normalize("NFKD", (s or "").translate(_FOLD_EXTRA)) if not unicodedata.combining(c))

_NAME_SUFFIX_TOK = {'jr', 'sr', 'ii', 'iii', 'iv', 'phd', 'md', 'dr', 'mr', 'mrs', 'ms', 'prof', 'sir'}
_TRANSLIT_DE = str.maketrans({'ä': 'ae', 'ö': 'oe', 'ü': 'ue', 'Ä': 'Ae', 'Ö': 'Oe', 'Ü': 'Ue', 'ß': 'ss'})


def fold_translit(s):
    """F432 (shadow test 2026-12-03): German transliteration before the accent folding - 'Machmüller' -> 'Machmueller' (the book folder of
    an import writes 'Lars Machmueller', Audible 'Lars Machmüller'; fold_accents alone gives 'Machmuller')."""
    return fold_accents(unicodedata.normalize('NFC', s or '').translate(_TRANSLIT_DE))


def match_author(abs_authors, web_author):
    if _match_author(abs_authors, web_author): return True
    # F432: also compared with ä/ö/ü/ß written as ae/oe/ue/ss on BOTH sides (Theft of Decks 1-4 got no ASIN: author ✗)
    if abs_authors and web_author and any(c in 'äöüÄÖÜß' for c in unicodedata.normalize('NFC', ' '.join(str(a or '') for a in abs_authors) + ' ' + web_author)):
        return _match_author(abs_authors, web_author, fold_translit)
    return False


def _match_author(abs_authors, web_author, fold=fold_accents):
    if not abs_authors or not web_author: return False
    # code loop 2026-12-01 (F145): an empty part ('A, B,' -> '') was 'contained' in every name, and a name ending in '.' ('Robert Downey
    # Jr.') gave an empty token - with the shared 'jr' that made two different people one ('Harry Connick Jr.'). Empty parts / tokens
    # never count, and titles / generational suffixes are no shared name word
    web_clean = [x for x in (fold(w).strip().lower() for w in web_author.split(','))
                 if {t for t in re.split(r'[^a-z0-9]+', x) if t} - _NAME_SUFFIX_TOK]  # 'Robert Downey, Jr.': the part 'jr.' alone is no name
    # F230 (parallel review round 3): a name in another script ('村上春樹', 'Лев Толстой') never matched - not even itself
    from abs_series import name_key as _nk_
    web_other = {k for k in (_nk_(w) for w in web_author.split(',')) if k}
    for abs_auth in abs_authors:
        abs_clean = fold(abs_auth).strip().lower()
        if not re.search(r'[a-z0-9]', abs_clean):
            if (k_ := _nk_(abs_auth)) and k_ in web_other: return True
            continue
        for wa in web_clean:
            # F172 (parallel review 2026-12-02): a plain substring made 'Ian Banks' = 'Brian Banks' - whole words only
            _w = lambda s_: ' ' + re.sub(r'[^a-z0-9]+', ' ', s_).strip() + ' '
            if _w(abs_clean).strip() and (_w(abs_clean) in _w(wa) or _w(wa) in _w(abs_clean)): return True
            if len(sq := re.sub(r'[^a-z0-9]', '', abs_clean)) >= 6 and sq == re.sub(r'[^a-z0-9]', '', wa): return True  # 'Inadvisably Compelled' = 'InadvisablyCompelled'
            a_tok = {t for t in re.split(r'[^a-z0-9]+', abs_clean) if t and t not in _NAME_SUFFIX_TOK}
            wa_tok = {t for t in re.split(r'[^a-z0-9]+', wa) if t and t not in _NAME_SUFFIX_TOK}
            if len({t_ for t_ in a_tok & wa_tok if len(t_) >= 2}) >= 2: return True  # F261: 'J.D. Robb' != 'J.D. Salinger' (initials no shared words)
            if len(a_tok.intersection(wa_tok)) == 1 and len(a_tok) == 1: return True
            a_list, w_list = [t for t in re.split(r'[^a-z0-9]+', abs_clean) if t], [t for t in re.split(r'[^a-z0-9]+', wa) if t]
            if len(a_list) >= 2 and len(w_list) >= 2 and a_list[-1] == w_list[-1] and a_list[0] != w_list[0] and (
                    (len(a_list[0]) == 1 and w_list[0].startswith(a_list[0])) or (len(w_list[0]) == 1 and a_list[0].startswith(w_list[0]))):
                return True  # 'R. Rowe' = 'Rob Rowe' (initial + same last name; other evidence still has to confirm)
    return False

def find_rating_recursive(obj):
    if isinstance(obj, dict):
        if 'rating' in obj and isinstance(obj['rating'], dict) and 'value' in obj['rating']:
             if is_valid_rating(obj['rating'].get('value')): return obj['rating']
        for k, v in obj.items():
            if res := find_rating_recursive(v): return res
    elif isinstance(obj, list):
        for item in obj:
            if res := find_rating_recursive(item): return res
    return None

def get_headers(domain=None):
    h = HEADERS_BASE.copy()
    if domain and "audible.de" in domain:
        h["Accept-Language"] = "de-DE,de;q=0.9,en-US;q=0.8,en;q=0.7"
    else:
        h["Accept-Language"] = "en-US,en;q=0.9"
    return h

def page_title(soup):
    return soup.title.get_text(strip=True)[:80] if soup and soup.title else ''

def fetch_url(url, params=None, domain=None, source=None):
    """GET a page and return (response, soup) or (None, None).
    source='goodreads' turns blocks into SourceBlockedException (skip Goodreads, keep running);
    for Audible blocks raise RateLimitException (pause / abort)."""
    def blocked(msg, hard=False):
        if source == 'goodreads': raise SourceBlockedException(msg)
        raise RateLimitException(msg, hard)

    r = None
    impersonate = source == 'goodreads' and GR_IMPERSONATE and not recorder.REPLAY_DIR  # replays never go live
    for attempt in (1, 2):  # One retry for transient network errors
        throttle('goodreads' if source == 'goodreads' else 'audible_web')
        try:
            if impersonate:
                r = gr_impersonated_get(url, params, get_headers(domain)['Accept-Language'])
            else:
                r = requests.get(url, headers=get_headers(domain), params=params, timeout=20)
            break
        except GR_CURL_ERRORS as e:
            logging.warning(f"        🌐 Request failed (try {attempt}/2, browser signature): {url} ({type(e).__name__})")
            if attempt == 1: time.sleep(3)
        except (requests.ConnectionError, requests.Timeout) as e:
            logging.warning(f"        🌐 Request failed (try {attempt}/2): {url} ({type(e).__name__})")
            if attempt == 1: time.sleep(3)
        except requests.RequestException as e:
            logging.warning(f"        🌐 Request failed: {url} ({type(e).__name__}: {e})")
            break
    if r is None: return None, None

    status, final_url = r.status_code, r.url
    if source == 'goodreads':
        if status in (429, 503) and (ra := retry_after_seconds(r)) is not None: GR_STATE['retry_after'] = ra
        if not recorder.REPLAY_DIR: gr_autothrottle(r)
    if status == 429: blocked(f"HTTP 429 on {final_url}", True)
    if status in (403, 503): blocked(f"HTTP {status} on {final_url}")
    # AWS WAF (Goodreads/Amazon) answers bot challenges with 202 + empty/JS body
    if status == 202 or r.headers.get('x-amzn-waf-action'):
        blocked(f"Bot challenge (HTTP {status}, waf={r.headers.get('x-amzn-waf-action')}) on {final_url}")
    if any(m in final_url for m in ('/user/sign_in', '/ap/signin', '/sign_in')):
        blocked(f"Redirected to login page: {final_url}")

    soup = BeautifulSoup(r.text, 'lxml')
    title = page_title(soup)
    if 'captcha' in title.lower() or 'robot check' in title.lower(): blocked(f"Captcha detected on {final_url}")
    if status != 200:
        logging.warning(f"        🌐 HTTP {status} for {final_url} (title: '{title}')")
        return None, None
    if len(r.text) < 2000:
        logging.warning(f"        🌐 Suspiciously small page ({len(r.text)} bytes) for {final_url} (title: '{title}')")
    return r, soup

def scrape_search_result_fallback(domain, asin):
    try:
        r, soup = fetch_url(f"https://{domain}/search", params={"keywords": asin, "ipRedirectOverride": "true"}, domain=domain)
        if not soup: return None
        item = soup.find('li', attrs={'data-asin': asin}) or (soup.find('div', attrs={'data-asin': asin}).find_parent('li') if soup.find('div', attrs={'data-asin': asin}) else None)
        if item:
            ratings = {}
            if rate_txt := item.find('span', class_=re.compile(r'ratingLabel|ratingText')):
                if m := re.search(r'(\d+[.,]?\d*)', rate_txt.get_text()):
                     if is_valid_rating(m.group(1).replace(',', '.')):
                           ratings['overall'] = m.group(1).replace(',', '.')
            if count_txt := item.find('span', class_=re.compile(r'ratingsLabel|ratingCount')):
                if m := re.search(r'([\d,.]+)', count_txt.get_text()): ratings['count'] = int(re.sub(r'[^\d]', '', m.group(1)))
            if not ratings.get('count') or not ratings.get('overall'):
                full_text = item.get_text()
                if not ratings.get('overall'):
                    if m := RE_TEXT_RATING.search(full_text):
                        if is_valid_rating(m.group(1).replace(',', '.')):
                            ratings['overall'] = m.group(1).replace(',', '.')
                if not ratings.get('count'):
                    if m := RE_TEXT_COUNT.search(full_text):
                        val = re.sub(r'[^\d]', '', m.group(0))
                        if val: ratings['count'] = int(val)
            if ratings.get('overall') and ratings.get('count'): return ratings
    except Exception: pass
    return None

# ================= CORE LOGIC =================

def audible_domains(language):
    """All marketplaces for a product lookup, the one matching the book language first."""
    first = MARKET_BY_LANG.get(map_language(language) if language else None, 'com')
    order = [first] + [m for m in AUDIBLE_MARKETS if m != first]
    return [f"www.audible.{m}" for m in order if m in AUDIBLE_MARKETS or m == first]

def search_domains(language):
    """Marketplaces used for an ASIN search (fewer, searches are expensive)."""
    lang = map_language(language) if language else None
    first = MARKET_BY_LANG.get(lang, 'com')
    second = 'co.uk' if first == 'com' else 'com'
    return [f"www.audible.{m}" for m in dict.fromkeys([first, second])]

def web_domains(language):
    """The web scraper fallback only knows audible.com and audible.de."""
    return ["www.audible.de", "www.audible.com"] if map_language(language) == 'German' else ["www.audible.com", "www.audible.de"]

_AUD_ISBN = {}
def audible_isbn(asin, domain):
    """ISBN of THIS audio edition (Audible response group product_details) - own small request, only as the LAST fallback for an empty or
    wrong ISBN field (the user prefers the print ISBN; the main product request stays unchanged). Cached per run."""
    if not asin or not domain or domain not in AUDIBLE_API_HOSTS: return None
    if (domain, asin) not in _AUD_ISBN:
        throttle('audible_api', AUDIBLE_API_HOSTS[domain])
        try:
            r = requests.get(f"https://{AUDIBLE_API_HOSTS[domain]}/1.0/catalog/products/{asin}", params={"response_groups": "product_details"},
                             headers={"User-Agent": FIXED_USER_AGENT, "Accept": "application/json"}, timeout=15)
            v = ((r.json().get('product') or {}).get('isbn') if r.status_code == 200 else None)
        except (requests.RequestException, ValueError): v = None
        _AUD_ISBN[(domain, asin)] = re.sub(r'[^0-9Xx]', '', str(v)).upper() if v else None
    return _AUD_ISBN[(domain, asin)]


def audio_isbn_fallback(asin, aud, abs_dur, narrators, asin_from_search, key, current_isbn):
    """Audible audio-edition ISBN as the last fallback: same recording only (runtime +-2 min AND shared narrator or a search-confirmed
    ASIN), valid checksum, never the ASIN itself (Audible sometimes stores the ASIN as ISBN), never one another book owns."""
    if not (HARDCOVER_ENABLED and not HC_STATE.get('disabled')): return None  # Hardcover (print ISBN) not asked in this run: wait, never fall back early
    if str(asin or '').strip().upper() in HC_ISBN_FAILED: return None  # F490: the print-ISBN query failed - ask again next run
    if not (asin and aud and abs_dur and aud.get('runtime_sec') and abs(abs_dur - aud['runtime_sec']) <= 120): return None
    if not (same_recording(abs_dur, narrators, aud) or asin_from_search): return None
    i = normalize_isbn(audible_isbn(aud.get('asin') or asin, aud.get('domain')))
    if not i or not isbn_checksum_ok(i) or i == str(asin).upper() or i == normalize_isbn(current_isbn) or (ISBN_OWNERS.get(i, set()) - {key}): return None
    return i


def audible_placeholder(p):
    """Audible's 'Series Advisor Placeholder' entries (loop 2026-11-30, Dragonsblood B075DPX7B6 on .de: publisher 'ZZZ – Series Advisor
    Placeholder', release 2200-01-01, sku PL_HLDR_...) are no audiobook: treated as not on Audible."""
    p = p or {}
    return 'placeholder' in str(p.get('publisher_name') or '').lower() or str(p.get('sku') or p.get('sku_lite') or '').startswith('PL_HLDR') \
        or str(p.get('release_date') or '')[:4] >= '2100'

def placeholder_publisher(name):
    """A publisher value that is Audible's placeholder text ('ZZZ – Series Advisor Placeholder')."""
    return bool(re.search(r'(?i)\bplaceholder\b|^\s*zzz\b', str(name or '')))

# F624 (publisher loop round 1, 2026-12-08): the publisher of a foreign-market or comic edition on an ENGLISH recording - the 2026-11-15 word
# list plus clear foreign-market names ('Hayabusa' = German manga imprint, 'Panini España', Spanish / Portuguese / Italian / Dutch / Swedish
# house words). Egmont stays out (Egmont UK publishes English books). Audible's value must not be such a publisher itself (_NEW).
FOREIGN_EDITION_PUB_RE = re.compile(r"(?i)\b(?:verlag|editorial|[ée]ditions?|edizioni|ediciones|editora|editrice|uitgeverij|f[öo]rlag|j'ai lu|bastei|"
                                    r"l[üu]bbe|heyne|goldmann|piper|carlsen|argon|hayabusa|panini|espa[ñn]a|comics?)\b")
FOREIGN_EDITION_NEW_RE = re.compile(r"(?i)\b(?:verlag|editorial|[ée]ditions?|edizioni|ediciones|editora|editrice|uitgeverij|f[öo]rlag|hayabusa|"
                                    r"panini|espa[ñn]a|comics?)\b")
# F624: a print / self-publishing placeholder ('Independently Published' = the print edition's KDP value) is no audiobook publisher
PRINT_PLACEHOLDER_PUB_RE = re.compile(r'(?i)^\s*(?:independently[- ]published|independent publisher|createspace\b.*|self[- ]?published|'
                                      r'kindle direct publishing|kdp)\s*$')
# F624: a format tag at the END of a publisher ('Oakhill Publishing (CD)') - the CD / MP3 edition's listing
PUB_FORMAT_TAG_RE = re.compile(r'(?i)\s*[(\[]\s*(?:(?:audio[\s-]*)?(?:cd|mp3|cassette)|audio(?:[\s-]*book)?)\s*[)\]]\s*$')

def get_audible_api(asin, domain):
    """Query the Audible catalog API for one marketplace.
    Returns a result dict in the same shape as the web scraper, 'missing' if the product
    is not available there, or None on errors (caller falls back to web scraping)."""
    host = AUDIBLE_API_HOSTS.get(domain)
    if not host: return None
    if (host, asin) in AUD_PREFETCH:  # loaded in bulk at the start of the run (aud_prefetch)
        p = AUD_PREFETCH[(host, asin)]
        return audible_result(p, asin, domain) if p.get('title') and not audible_placeholder(p) else 'missing'
    throttle('audible_api', host)
    url = f"https://{host}/1.0/catalog/products/{asin}"
    try:
        r = requests.get(url, params={"response_groups": AUDIBLE_API_GROUPS, "image_sizes": "500,1215"},
                         headers={"User-Agent": FIXED_USER_AGENT, "Accept": "application/json"}, timeout=15)
    except requests.RequestException as e:
        logging.warning(f"        🌐 Audible API request failed ({host}): {type(e).__name__}: {e}")
        return None
    if r.status_code == 429: raise RateLimitException(f"HTTP 429 on {host} (API)", True)
    if r.status_code == 404: return 'missing'
    if r.status_code != 200:
        logging.warning(f"        🌐 Audible API HTTP {r.status_code} on {host}")
        return None
    try: p = r.json().get('product') or {}
    except ValueError:
        logging.warning(f"        🌐 Audible API returned no JSON on {host}")
        return None
    if not p.get('title'): return 'missing'  # Product not sold in this marketplace
    if audible_placeholder(p): return 'missing'
    return audible_result(p, asin, domain)


AUD_PREFETCH = {}  # (api host, asin) -> catalog product of this run (bulk request, 50 per request)


def file_tag_subtitle(item):
    """The subtitle tag of the book's audio files (ABS puts it back into an empty subtitle at every scan), or ''."""
    for f in ((item or {}).get('media') or {}).get('audioFiles') or []:
        t = str(((f or {}).get('metaTags') or {}).get('tagSubtitle') or '').strip()
        if t: return t
    return ''

def aud_prefetch_asins(host, asins):
    """Search candidates of one store in ONE bulk request (speed check 2026-11-15: about every third Audible request of a run was a
    single candidate product, each waiting for the per-host throttle). Products the answer lacks are asked singly as before."""
    asins = [a for a in dict.fromkeys(asins) if re.fullmatch(r'[A-Z0-9]{10}', str(a or ''))]
    if len(asins) < 2: return
    throttle('audible_api', host)
    try:
        r = requests.get(f"https://{host}/1.0/catalog/products", params={"asins": ",".join(asins[:50]), "response_groups": AUDIBLE_API_GROUPS,
                         "image_sizes": "500,1215"}, headers={"User-Agent": FIXED_USER_AGENT, "Accept": "application/json"}, timeout=30)
        prods = r.json().get('products') if r.status_code == 200 else None
    except (requests.RequestException, ValueError): prods = None
    for p in prods or []:
        if p.get('asin') in asins and p.get('title'):
            with IO_LOCK: AUD_PREFETCH[(host, p['asin'])] = p

def aud_prefetch(items):
    """The product of every queued book from its preferred store in bulk (50 ASINs per request instead of one request per book -
    each single request waits for the per-host throttle). A product the bulk answer does not contain is asked singly as before."""
    by_host = {}
    for it in items:
        md = (it.get('media') or {}).get('metadata') or {}
        a = str(md.get('asin') or '').strip()
        if not re.fullmatch(r'[A-Z0-9]{10}', a): continue
        dom = f"www.audible.{MARKET_BY_LANG.get(map_language(md.get('language')) if md.get('language') else None, 'com')}"
        if dom in AUDIBLE_API_HOSTS: by_host.setdefault(AUDIBLE_API_HOSTS[dom], set()).add(a)
    n = 0
    for host, asins in by_host.items():
        asins = sorted(asins)
        for i in range(0, len(asins), 50):
            throttle('audible_api', host)
            try:
                r = requests.get(f"https://{host}/1.0/catalog/products", params={"asins": ",".join(asins[i:i + 50]), "response_groups": AUDIBLE_API_GROUPS,
                                 "image_sizes": "500,1215"}, headers={"User-Agent": FIXED_USER_AGENT, "Accept": "application/json"}, timeout=30)
                prods = r.json().get('products') if r.status_code == 200 else None
            except (requests.RequestException, ValueError): prods = None
            if prods is None: break  # throttled / blocked / not recorded: the books are asked one by one as before
            for p in prods:
                if p.get('asin') in asins[i:i + 50]: AUD_PREFETCH[(host, p['asin'])] = p; n += 1
    if n: logging.info(f"Audible: {n} product(s) loaded in bulk ({sum(len(v) for v in by_host.values())} queued books with an ASIN).")


def audible_result(p, asin, domain):
    """Catalog product -> result dict (same shape as the web scraper)."""
    res = {'domain': domain, 'source': 'API', 'page_ok': True, 'title_raw': (p.get('title') or '').strip() or p.get('title'), 'asin': p.get('asin') or asin,
           'authors_raw': [a['name'].strip() for a in (p.get('authors') or []) if str(a.get('name') or '').strip()],
           'authors_asin': [{'name': a.get('name'), 'asin': a.get('asin')} for a in (p.get('authors') or []) if a.get('name') and a.get('asin')],
           'runtime_sec': int(p.get('runtime_length_min') or 0) * 60}
    if str(p.get('subtitle') or '').strip(): res['subtitle_raw'] = p['subtitle'].strip()  # Audible's values can carry spaces (audit 2026-11-28)
    from abs_series import is_role_credit, role_base
    ed0_ = anthology_editor(res['authors_raw'])
    ROLE_NAMES.update(role_base(a) for a in res['authors_raw'] if is_role_credit(a) and role_base(a) != ed0_)  # learn illustrators/translators for the clean-up
    if ed0_: ROLE_NAMES.discard(ed0_)  # an anthology's editor (Audible's FIRST credit) is its main author, no role name (Unfettered, 2026-11-29)
    rating = p.get('rating') or {}
    def dist(name):
        d = rating.get(name) or {}
        return d.get('display_average_rating') or d.get('average_rating'), int(d.get('num_ratings') or 0)
    overall, count = dist('overall_distribution')
    performance, _ = dist('performance_distribution')
    story, _ = dist('story_distribution')
    res['count'] = count
    if count and is_valid_rating(overall): res['overall'] = str(overall)
    if count and is_valid_rating(performance): res['performance'] = str(performance)
    if count and is_valid_rating(story): res['story'] = str(story)

    # Convert to the 'meta_raw' shape the metadata sync already understands
    categories = []
    ladders = [l.get('ladder') or [] for l in (p.get('category_ladders') or [])]
    if any(len(l) >= 2 for l in ladders): ladders = [l for l in ladders if len(l) >= 2]  # skip bare top-level categories
    for lad in ladders:
        ladder = {'ladder': lad}
        # Only the finest level of each ladder ('Space Opera' instead of 'Science Fiction & Fantasy' > 'Science Fiction' > 'Space Opera')
        leaf = ((ladder.get('ladder') or [{}])[-1] or {}).get('name')
        if leaf and leaf not in categories: categories.append(leaf)
    # audit 2026-11-16: leaves that are only themes ('Time Travel', 'Coming of Age' -> tags) or no genre ('Literature & Fiction') left the
    # book with NO genre ('Bookbound Bunny 2': the genre cleanup never writes an empty list) - then the nearest real genre above each leaf
    from abs_series import canonical_genre as _cg
    if categories and not any(_cg(map_genre(c_, domain)) for c_ in categories):
        for lad in ladders:
            up_ = next((n_ for n_ in (x.get('name') for x in reversed(lad[:-1]) if isinstance(x, dict)) if n_ and _cg(map_genre(n_, domain))), None)
            if up_ and up_ not in categories: categories.append(up_)
    res['narrators_raw'] = [n['name'].strip() for n in (p.get('narrators') or []) if str(n.get('name') or '').strip()]
    res['summary'] = strip_promo_lead(p.get('publisher_summary') or p.get('merchandising_summary'))
    res['summary'] = strip_runtime_tail(res['summary'])  # F475: a closing reading / running-time note is no blurb
    # F352 (parallel review round 11): the index entry only for the store answer get_audible_data USES, and only from the publisher text -
    # every store wrote it (the last one won, merchandising teasers of 67 chars); kept here as a candidate
    res['_sum_idx'] = (p['asin'], p.get('title') or '', _sum_norm(strip_runtime_tail(strip_promo_lead(p.get('publisher_summary'))))[:800]) if p.get('publisher_summary') and p.get('asin') else None
    res['adult'] = bool(p.get('is_adult_product'))
    imgs = {k: v for k, v in (p.get('product_images') or {}).items() if str(k).isdigit() and v}
    if imgs:
        # the original size: the largest requested size (1215) without its size suffix '._SL1215_' (user 2026-11-15: ABS's own Audible
        # match gives 2400x2400, the script gave 1215x1215); the sized URL stays as fallback
        res['cover_url_small'] = imgs[max(imgs, key=int)]
        res['cover_url'] = re.sub(r'\._[A-Z]{2}\d+_(?=\.[a-z]+$)', '', res['cover_url_small'])
    res['meta_raw'] = {
        'language': p.get('language'),
        'publisher': {'name': p['publisher_name'].strip()} if str(p.get('publisher_name') or '').strip() else None,  # 'Brilliance Audio ' (audit 2026-11-28)
        'releaseDate': p.get('release_date') or p.get('issue_date'),
        'format': p.get('format_type'),
        'categories': [{'name': c} for c in categories],
        # genre rework 2026-11-16: the whole ladders (English names) - the leaf alone lost its context ('Fantasy > Epic' -> 'Epic')
        'ladders': [[(map_genre(x.get('name'), domain) or '') for x in lad if isinstance(x, dict)] for lad in ladders],
        # series loop 2026-11-15: Audible's 'The Sword of Shannara (Unabridged)' series - the format label is no part of a series name
        'series': [{'name': __import__('abs_series').strip_series_format(s.get('title')), 'part': aud_part(s.get('sequence')), 'asin': s.get('asin')}
                   for s in (p.get('series') or []) if s.get('title')],
    }
    note_series(p.get('series'))
    return res

_AUD_POOL = ThreadPoolExecutor(max_workers=len(ALL_MARKETS) * 2, thread_name_prefix='audible')  # F346 (workers of several books share it)

def index_summary(res):
    """F352/F353: the publisher text of the Audible answer a book USES goes into SUMMARY_INDEX (F89 / other-book checks). Called from
    get_audible_data and before the description step (the preferred-store path bypasses get_audible_data - most books)."""
    if isinstance(res, dict) and (si_ := res.get('_sum_idx')) and si_[2]:
        with IO_LOCK: SUMMARY_INDEX[si_[0]] = [si_[1], si_[2]]

def get_audible_data(asin, language, skip=()):
    """Audible ratings + metadata from the catalog API. All marketplaces (minus 'skip') are asked IN PARALLEL (separate servers); the
    first hit in store order wins (the book language's store first). Only when the API could not answer (errors) the product pages are
    scraped; a product that every store answers as 'not available' is gone - no page scraping (it only ever gave a soft 404)."""
    if not asin: return None
    if not USE_AUDIBLE_API: return get_audible_data_web(asin, language)
    domains = [d for d in audible_domains(language) if d not in skip]
    # F346 (parallel review round 10): a new pool per call = new threads = a new TCP/TLS connection per store and book (net_guard keeps one
    # session per THREAD) - ~8000 throw-away connections per 2000 books. One pool for the whole run
    futs = [_AUD_POOL.submit(get_audible_api, asin, d) for d in domains]
    # F211 (parallel review round 2): ex.map re-raised the first exception - a 429 from a minor store threw away the preferred store's
    # product and counted the book as rate-limited. A store's 429 only counts when no store before it in the order had the product
    answers, rl_ = [], None
    for f_ in futs:
        try: answers.append(f_.result())
        except RateLimitException as e_:
            if not any(isinstance(x, dict) for x in answers): rl_ = rl_ or e_
            answers.append(None)
    if rl_ is not None and not any(isinstance(x, dict) for x in answers): raise rl_
    api_error, missing = False, [d.replace('www.audible.', '.') for d in skip]
    if rl_ is not None and answers and answers[0] is None: raise rl_  # F356: the preferred store is rate-limited - back off, no other numbers
    for i_, (domain, res) in enumerate(zip(domains, answers)):
        if res is None and i_ == 0 and not skip and domain in ('www.audible.com', 'www.audible.de'):
            # F354 (parallel review round 12): the PREFERRED store failed (error / timeout) - another store's numbers (and metadata) were taken,
            # next run the preferred again: the line jumped. The web fallback asks the preferred store's page instead
            logging.info(f"      -> Audible API: {domain} did not answer - its product page instead of another store's numbers")
            return get_audible_data_web(asin, language)
        if res is None: api_error = True; continue
        if res == 'missing':
            missing.append(domain.replace('www.audible.', '.'))
            continue
        logging.info(f"      -> Audible API: found on {domain}" + (f" (not on {', '.join(missing)})" if missing else ""))
        if res['count'] > 0 and res.get('overall'):
            logging.info(f"        ✅ SUCCESS on {domain} (Count: {res['count']}, Rating: {round(safe_float(res['overall']), 2)})")
        else:
            logging.info(f"        ℹ️ Product exists on {domain}, but has no ratings yet.")
        index_summary(res)  # F352
        return res
    if not api_error:
        logging.info(f"      -> Audible API: ASIN not available on {', '.join(missing) or '-'} (gone from Audible)")
        return None
    logging.info(f"      -> Audible API: ASIN not available on {', '.join(missing) or '-'} (API errors), falling back to web scraping...")
    return get_audible_data_web(asin, language)

def get_audible_data_web(asin, language):
    if not asin: return None
    domains = web_domains(language)

    best_result = None

    for domain in domains:
        logging.info(f"      -> Checking {domain}...")
        url = f"https://{domain}/pd/{asin}?ipRedirectOverride=true"
        cookies = {}
        if "audible.de" in domain: cookies["audible_site_preference"] = "de"
        elif "audible.com" in domain: cookies["audible_site_preference"] = "us"
        headers = get_headers(domain)

        try:
            throttle('audible_web')
            r = requests.get(url, headers=headers, cookies=cookies, timeout=15)
            txt_lower = r.text.lower()
            soup = BeautifulSoup(r.text, 'lxml')
            title_lower = (soup.title.text if soup.title else "").lower()
            
            soft_404_markers = ["looks like this title is no longer available", "titel ist leider nicht verfügbar", "no results for", "keine ergebnisse für"]
            if any(marker in txt_lower for marker in soft_404_markers) or "search" in title_lower:
                logging.info(f"        ⚠️ Soft-404 (Not Available/No Results/Search Page) on {domain}")
                if domain in ["www.audible.com", "www.audible.de"]:
                    if fb := scrape_search_result_fallback(domain, asin):
                        logging.info(f"        ✅ Found via Search Fallback (Soft-404) (Count: {fb['count']})")
                        fb['domain'] = domain
                        return fb
                continue

            if r.status_code == 404 or "/pderror" in r.url:
                logging.info(f"        ❌ 404/Error on {domain}")
                if domain in ["www.audible.com", "www.audible.de"]:
                    if fb := scrape_search_result_fallback(domain, asin):
                        logging.info(f"        ✅ Found via Search Fallback (404) (Count: {fb['count']})")
                        fb['domain'] = domain
                        return fb
                continue

            ratings = {'domain': domain}
            raw_text = r.text
            try:
                if link_us := soup.find('link', attrs={'hreflang': 'en-us'}):
                    href = link_us.get('href', '').strip()
                    if "www.audible.com/" in href and (m := re.search(r'([A-Z0-9]{10})', href)):
                        ratings['variant_asin_us'] = m.group(1)
                if link_de := soup.find('link', attrs={'hreflang': 'de-de'}):
                    href = link_de.get('href', '').strip()
                    if "www.audible.de/" in href and (m := re.search(r'([A-Z0-9]{10})', href)):
                        ratings['variant_asin_de'] = m.group(1)
            except Exception: pass
            
            try:
                for json_script in soup.find_all('script', type='application/json'):
                    if json_script.string and '"duration"' in json_script.string:
                        try:
                            md = json.loads(json_script.string)
                            if isinstance(md, list): md = md[0]
                            if isinstance(md, dict) and 'duration' in md:
                                ratings['meta_raw'] = md
                                break
                        except Exception: continue
            except Exception: pass

            if h1 := soup.find('h1', slot='title'): ratings['title_raw'] = h1.get_text(strip=True)
            if h2 := soup.find('h2', slot='subtitle'): ratings['subtitle_raw'] = h2.get_text(strip=True)

            if sum_tag := soup.find('adbl-rating-summary'):
                if is_valid_rating(sum_tag.get('performance-value')): ratings['performance'] = sum_tag.get('performance-value')
                if is_valid_rating(sum_tag.get('story-value')): ratings['story'] = sum_tag.get('story-value')
                if st := sum_tag.find('adbl-star-rating'): 
                    if is_valid_rating(st.get('value')): ratings['overall'] = st.get('value')
                    ratings['count'] = st.get('count')

            if not ratings.get('count') or not ratings.get('overall'):
                for s in soup.find_all('script', type='application/ld+json'):
                    try:
                        d = json.loads(s.string)
                        for i in (d if isinstance(d, list) else [d]):
                            if 'aggregateRating' in i: 
                                val = i['aggregateRating'].get('ratingValue')
                                if is_valid_rating(val): ratings['overall'] = val
                                c_val = i['aggregateRating'].get('ratingCount') or i['aggregateRating'].get('reviewCount')
                                if c_val: ratings['count'] = int(c_val)
                    except Exception: pass

            if not ratings.get('count') or not ratings.get('overall'):
                for s in soup.find_all('script', type='application/json'):
                    try:
                        d = json.loads(s.string)
                        if 'rating' in d and isinstance(d['rating'], dict):
                            val = d['rating'].get('value')
                            cnt = d['rating'].get('count')
                            if is_valid_rating(val): ratings['overall'] = val
                            if cnt: ratings['count'] = int(cnt)
                            if ratings.get('overall') and ratings.get('count'): break
                    except Exception: pass

            if not ratings.get('count'):
                if m := RE_RAW_STORY.search(raw_text):
                     if is_valid_rating(m.group(1)): ratings['story'] = m.group(1)
                if m := RE_RAW_PERFORMANCE.search(raw_text):
                     if is_valid_rating(m.group(1)): ratings['performance'] = m.group(1)
                if m := RE_RAW_OVERALL.search(raw_text):
                     if is_valid_rating(m.group(1)): ratings['overall'] = m.group(1)
                if m := RE_RAW_COUNT.search(raw_text): ratings['count'] = m.group(1)

            count = int(ratings.get('count', 0))
            overall_val = safe_float(ratings.get('overall'))
            
            if count > 0 and overall_val > 0:
                ov = round(overall_val, 2)
                logging.info(f"        ✅ SUCCESS on {domain} (Count: {count}, Rating: {ov})")
                return ratings
            else:
                logging.info(f"        ⚠️ Page OK (200), but 0 Ratings/Invalid Rating found. Attempting Search Fallback...")
                if fb := scrape_search_result_fallback(domain, asin):
                     logging.info(f"        ✅ Found via Search Fallback (Page OK but empty) (Count: {fb['count']})")
                     fb['domain'] = domain
                     if ratings.get('meta_raw'): fb['meta_raw'] = ratings['meta_raw'] 
                     return fb
                # Product page exists (has a title) but nobody has rated it yet -> new release, not a broken ASIN
                page_ok = bool(ratings.get('title_raw') or ratings.get('meta_raw'))
                if best_result is None or (page_ok and not best_result.get('page_ok')):
                    best_result = {'count': 0, 'source': 'Empty', 'domain': domain, 'page_ok': page_ok}
                    for k in ('meta_raw', 'title_raw', 'subtitle_raw'):
                        if ratings.get(k): best_result[k] = ratings[k]

        except Exception as e:
            logging.error(f"        ⚠️ Request failed: {e}")
            continue

    if best_result: return best_result
    return None

# Words that make up Audible's marketing suffixes (': A LitRPG Adventure', ': A Xianxia Cultivation Novel')
MARKETING_WORDS = {'litrpg', 'gamelit', 'progression', 'cultivation', 'xianxia', 'wuxia', 'isekai', 'adventure', 'adventures',
                   'novel', 'fantasy', 'series', 'saga', 'thriller', 'romance', 'epic', 'slice', 'life', 'apocalypse',
                   'apocalyptic', 'dungeon', 'core', 'system', 'harem', 'mystery', 'cozy', 'scifi', 'sci', 'fi', 'space',
                   'opera', 'military', 'portal', 'urban', 'dark', 'progressive', 'monster', 'tamer', 'crafting', 'base',
                   'building', 'kingdom', 'reincarnation', 'magic', 'academy', 'superhero', 'post', 'survival'}

def search_match_score(abs_title, found_title, found_sub):
    """Title score for search candidates. Unlike title_similarity():
    - a subtitle never adds containment points ('The Hunger Games' vs 'Mockingjay' + 'The Hunger Games, Book 3')
    - a LONGER Audible title only counts if the ABS title has a volume number that matches
      ('A Thousand Li' vs 'A Thousand Li: The Fourth Wall' = other book; 'Beware of Chicken 4' vs
      'Beware of Chicken 4: A Xianxia Cultivation Novel' = same book)."""
    na, nf = normalize_title_text(abs_title), normalize_title_text(found_title)
    if not na or not nf: return 0.0
    score = max(difflib.SequenceMatcher(None, na, nf).ratio(),
                difflib.SequenceMatcher(None, na, normalize_title_text(f"{found_title} {found_sub or ''}")).ratio())
    # F313 (parallel review round 6): a SPLIT part ('Iron Gold (Part 2 of 2) (Dramatized Adaptation)') is not the whole book - the brackets
    # are stripped by the normalizer, so it scored 1.00 and won over the plain 'Iron Gold' in the same list
    if (sp_ := re.compile(r'(?i)\bpart\s+(?:\d+|one|two|three|four)\s+of\s+(?:\d+|two|three|four)\b')).search(found_title or '') and not sp_.search(abs_title or ''):
        return min(score, 0.75)
    if na == nf: return 1.0
    if len(nf.split()) >= 3 and f" {nf} " in f" {na} ": score = max(score, 0.85)          # Audible title inside ABS title
    if nf.startswith(na + " ") and re.search(r'\d', na):                                    # ABS title + subtitle on Audible
        score = max(score, 0.85)  # the number in the ABS title is part of the match, so it is the same volume
    if nf.startswith(na + " ") and not extract_volume(found_title):
        extra = set(nf[len(na):].split())
        if extra & MARKETING_WORDS: score = max(score, 0.85)  # 'A Farm in the Afterlife: A Slice-of-Life LitRPG Adventure'
    if len(na.split()) >= 3 and nf.endswith(" " + na): score = max(score, 0.85)  # 'Vainqueur the Dragon II: The Year of the Rogues'
    for sep in (':', ' - '):  # 'Robot Swarms: A Gripping LitRPG Adventure' vs 'Robot Swarms': the tail is marketing (needs a marketing word, so 'Dune: Messiah' never equals 'Dune')
        if sep in (abs_title or ''):
            for head, tail in {tuple(abs_title.split(sep, 1)), tuple(abs_title.rsplit(sep, 1))}:  # first AND last separator ('Fate Hollow Academy: Term 1: A Gripping LitRPG Adventure')
                if normalize_title_text(head) == nf and set(normalize_title_text(tail).split()) & MARKETING_WORDS: score = max(score, 0.9)
    if ':' in (abs_title or '') and found_sub:  # the ABS title carries Audible's subtitle (start): 'Homeland: Legend of Drizzt' = 'Homeland' + 'Legend of Drizzt: Dark Elf Trilogy, Book 1'
        head, tail = (normalize_title_text(x) for x in abs_title.split(':', 1))
        if head == nf and len(tail.split()) >= 2 and (normalize_title_text(found_sub) + ' ').startswith(tail + ' '): score = max(score, 0.9)
    head_last = (abs_title or '').rsplit(':', 1)[0] if ':' in (abs_title or '') else ''  # everything before the LAST colon ('Fate Hollow Academy: Term 1')
    if extract_volume(found_title) and not (extract_volume(abs_title) | extract_volume(re.split(r'\s*[:\u2013-]\s+', abs_title or '')[0]) | extract_volume(head_last)):  # the number may sit in the title head ('Gangster 2: A Gripping LitRPG Adventure')
        score = min(score, 0.75)  # 'Hell Mode' vs 'Hell Mode, Volume 3': could be any volume
    return score

LAST_SEARCH = _TLDict('last_search', {'related': None})  # best same-title/same-author candidate of the last search (other edition), per thread

# ---------------- Audible series listing path (finds products the catalog search does not return) ----------------
SERIES_ASIN_FILE = os.path.join(SCRIPT_DIR, 'audible_series.json')  # {series title: [series asin]}, filled from every product we load
SERIES_ASINS = {}      # raw series title -> set(series asin)
_SERIES_CHILDREN = {}  # (api host, series asin) -> [child asin]  (per store: a series ASIN unknown on .de must not hide its children on .com)
try:
    for _t, _a in (json.load(open(SERIES_ASIN_FILE, encoding='utf-8')) if os.path.exists(SERIES_ASIN_FILE) else {}).items():
        SERIES_ASINS[_t] = set(_a)
except (OSError, ValueError, AttributeError, TypeError): _RW_BLOCKED.add(SERIES_ASIN_FILE)  # F136: never saved over at exit

def note_series(series_list):
    for s in series_list or []:
        if s.get('asin') and s.get('title'): SERIES_ASINS.setdefault(s['title'], set()).add(s['asin'])

def _atomic_dump(path, obj):
    """json.dump into a temp file + os.replace: a crash while writing never leaves a half-written file behind."""
    tmp = f"{path}.tmp{os.getpid()}"
    try:
        with open(tmp, 'w', encoding='utf-8') as f: json.dump(obj, f, ensure_ascii=False)
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp): os.remove(tmp)

def save_series_asins():
    if SERIES_ASIN_FILE in _RW_BLOCKED: return  # F136: the file could not be read at the start - the few names of this run never replace it
    try:
        os.makedirs(os.path.dirname(SERIES_ASIN_FILE) or '.', exist_ok=True)
        # F175 (parallel review 2026-12-02): every process dumped ITS copy at exit - the last one erased what the others learned. Union with the file
        try:
            for t, a in (json.load(open(SERIES_ASIN_FILE, encoding='utf-8')) if os.path.exists(SERIES_ASIN_FILE) else {}).items():
                SERIES_ASINS.setdefault(t, set()).update(a)
        except (OSError, ValueError, AttributeError, TypeError): pass
        _atomic_dump(SERIES_ASIN_FILE, {t: sorted(a) for t, a in list(SERIES_ASINS.items())})
    except OSError: pass
atexit.register(save_series_asins)

AUTHOR_LINKS_FILE = os.path.join(SCRIPT_DIR, 'audible_authors.json')  # ABS author spelling -> Audible author record IDs (proof that two spellings are one person)
AUTHOR_LINKS = {}
try:
    for _n, _a in (json.load(open(AUTHOR_LINKS_FILE, encoding='utf-8')) if os.path.exists(AUTHOR_LINKS_FILE) else {}).items(): AUTHOR_LINKS[_n] = set(_a)
except (OSError, ValueError, AttributeError, TypeError): _RW_BLOCKED.add(AUTHOR_LINKS_FILE)  # F136

def note_author_links(abs_authors, aud_data):
    """Only for single-author books: the ABS author and the Audible author of the SAME verified product are the same person."""
    aa = (aud_data or {}).get('authors_asin') or []
    names = [a for a in (abs_authors or []) if a]
    if len(names) == 1 and len(aa) == 1 and aa[0].get('asin'):
        from abs_series import plausible_same_person
        if plausible_same_person(names[0], aa[0].get('name') or ''):  # ABS lists the translator sometimes: that is no second spelling
            AUTHOR_LINKS.setdefault(names[0], set()).add(aa[0]['asin'])

def save_author_links():
    if AUTHOR_LINKS_FILE in _RW_BLOCKED: return  # F136
    try:
        try:  # F175: union with what other processes saved meanwhile
            for n, a in (json.load(open(AUTHOR_LINKS_FILE, encoding='utf-8')) if os.path.exists(AUTHOR_LINKS_FILE) else {}).items():
                AUTHOR_LINKS.setdefault(n, set()).update(a)
        except (OSError, ValueError, AttributeError, TypeError): pass
        _atomic_dump(AUTHOR_LINKS_FILE, {n: sorted(a) for n, a in list(AUTHOR_LINKS.items())})
    except OSError: pass
atexit.register(save_author_links)

def series_candidates(abs_series, authors_list, duration, domain):
    """ASINs of books in the same Audible series as ABS's series. Audible's catalog search misses some (older) products, a series
    listing does not. Children are prefiltered with ONE bulk request: runtime within 10 min and matching author."""
    from abs_series import series_key
    keys = [series_key(x.get('name') or '') for x in (abs_series or []) if x.get('name')]
    exact, ranked = [], []
    words = lambda s: {w for w in s.split() if len(w) >= 4}
    for title, asins in list(SERIES_ASINS.items()):  # copy: another worker may add a series meanwhile
        sk = series_key(title)
        if any(k and (sk == k or sk.startswith(k + ' ')) for k in keys): exact.append((sk != (keys[0] if keys else ''), len(sk), sorted(asins))); continue
        # looser: ABS 'Dune Universe' vs Audible 'DUNE: Prelude to Dune' share a significant word (candidates are filtered hard afterwards)
        shared = max((len(words(sk) & words(k)) for k in keys if k), default=0)
        if shared: ranked.append((-shared, len(sk), sorted(asins)))
    # most relevant first (exact name, then most shared words, then shorter name): the request cap below must never drop the right
    # series just because its ASIN sorts late (the series file grows with every product loaded)
    wanted = list(dict.fromkeys(a for _, _, asins in sorted(exact) + sorted(ranked)[:10] for a in asins))
    if not wanted or not duration: return []
    host, hdr = AUDIBLE_API_HOSTS[domain], {"User-Agent": FIXED_USER_AGENT, "Accept": "application/json"}
    children = []
    for sa in wanted[:24]:  # one request per series ASIN, cached for the whole run
        if (host, sa) not in _SERIES_CHILDREN:
            throttle('audible_api', host)
            try:
                r = requests.get(f"https://{host}/1.0/catalog/products/{sa}", params={"response_groups": "relationships"}, headers=hdr, timeout=15)
                rel = ((r.json().get('product') or {}).get('relationships') or []) if r.status_code == 200 else []
            except (requests.RequestException, ValueError): rel = []
            _SERIES_CHILDREN[(host, sa)] = [x['asin'] for x in rel if x.get('relationship_to_product') == 'child' and x.get('asin')]
        children += [c for c in _SERIES_CHILDREN[(host, sa)] if c not in children]
    out = []
    for i in range(0, len(children), 50):
        throttle('audible_api', host)
        try:
            r = requests.get(f"https://{host}/1.0/catalog/products", params={"asins": ",".join(children[i:i + 50]), "response_groups": "product_attrs,contributors,media"},
                             headers=hdr, timeout=20)
            prods = (r.json().get('products') or []) if r.status_code == 200 else []
        except (requests.RequestException, ValueError): prods = []  # (F508 kept partial lists: the book search needs them - House Harkonnen)
        for p in prods:
            rt = int(p.get('runtime_length_min') or 0) * 60
            if rt and abs(rt - duration) <= max(600, 0.25 * duration) and match_author(authors_list, ', '.join(a.get('name') or '' for a in (p.get('authors') or []))):
                out.append((abs(rt - duration), p["asin"]))
    return [a for _, a in sorted(out)]  # closest runtime first


def same_person_name(a, b):
    """Same name regardless of word order and accents ('Isshiki Ichika' = 'Ichika Isshiki': Japanese name order)."""
    tok = lambda s: sorted(re.sub(r"[^a-z ]", " ", fold_accents(s or "").lower()).split())
    return bool(tok(a)) and tok(a) == tok(b)

LAST_MATCH = _TLDict('last_match')  # evidence of the last accepted search hit: {asin, confirmed, evidence[]} (per thread)
SEARCH_CTX = _TLDict('search_ctx')  # {'old_title','old_authors',...}: what the current ASIN in ABS points to (set by the caller, per thread)


def preferred_twin(lang, key):
    """After an accepted search hit: the SAME recording as another listing that fits better - in the preferred store of the
    PRODUCT language (English -> .com, German -> .de) when the hit came from another store, or with ABS's publisher+year when
    the hit lacks them. The ratings are the point of the tool: a twin is only taken with AT LEAST as many ratings as the hit
    (a UK publisher listing with 94 ratings never replaces the US one with 8,275).
    Twin = same narrators, matching authors, runtime within 2 min of the hit, title score >= 0.85 vs the hit, not owned by
    another book. One targeted query (title + author + narrator of the hit). Returns (asin, why) or None."""
    m = LAST_MATCH
    if not (m.get('asin') and m.get('confirmed') and m.get('narrators') and m.get('authors') and m.get('runtime')): return None
    plang = map_language(m.get('lang')) if m.get('lang') else (map_language(lang) if lang else None)
    pref = PREFERRED_STORE.get(plang) if plang else None
    other_store = bool(pref and m.get('domain') != pref)
    want_pub = bool(not m.get('pub_year') and SEARCH_CTX.get('pub') and SEARCH_CTX.get('year'))
    if not (other_store or want_pub): return None
    domain = pref if other_store else m.get('domain')
    norm = lambda xs: {_k_ for x in xs if x and (_k_ := name_key(x))}
    throttle('audible_api', AUDIBLE_API_HOSTS[domain])
    try:
        r = requests.get(f"https://{AUDIBLE_API_HOSTS[domain]}/1.0/catalog/products",
                         params={"num_results": 20, "title": m['title'], "author": m['authors'][0], "narrator": m['narrators'][0], "response_groups": "product_attrs"},
                         headers={"User-Agent": FIXED_USER_AGENT, "Accept": "application/json"}, timeout=15)
        prods = (r.json().get('products') or []) if r.status_code == 200 else []
    except (requests.RequestException, ValueError): return None
    def pick(asins, best):
        for c in asins:
            if not c or c == m['asin'] or (ASIN_OWNERS.get(c, set()) - {key}): continue
            p = get_audible_api(c, domain)
            if not isinstance(p, dict) or not p.get('runtime_sec') or abs(p['runtime_sec'] - m['runtime']) > 120: continue
            if norm(p.get('narrators_raw') or []) != norm(m['narrators']) or not match_author(m['authors'], ", ".join(p.get('authors_raw') or [])): continue
            if search_match_score(m['title'], p.get('title_raw') or '', p.get('subtitle_raw')) < 0.85 and search_match_score(p.get('title_raw') or '', m['title'], None) < 0.85: continue
            tv, want = volume_of(p.get('title_raw'), p.get('subtitle_raw')), (extract_volume(m['title']) or SEARCH_CTX.get('want_vol') or set())
            if tv and want and not tv & want: continue  # 'Mushoku Tensei: ..., Vol. 21' is no twin of the bare-titled vol. 22 (same narrator, similar runtime)
            pub = ((p.get('meta_raw') or {}).get('publisher') or {}).get('name') or ''
            yr = str(parse_release_year((p.get('meta_raw') or {}).get('releaseDate')) or '')
            pub_ok = bool(SEARCH_CTX.get('pub') and plain_key(pub) == plain_key(str(SEARCH_CTX['pub'])) and yr == str(SEARCH_CTX.get('year')))
            if want_pub and not pub_ok and not other_store: continue  # same store: only a publisher+year match is a better listing
            cnt = int(p.get('count') or 0)
            # user rule 2026-11-08/17: English -> audible.com, German -> audible.de is very important. The ratings guard (2026-11-04:
            # a UK listing must not push out the US one) applies within a store; INTO the preferred store one rating is enough
            # (none -> '0 ratings' would send the book back to the other store)
            if (cnt < 1) if other_store else (cnt < m.get('count', 0)): continue  # fewer ratings than the hit: never a better listing (same store)
            if best is None or (cnt, pub_ok) > (best[3], best[2]): best = (c, p.get('title_raw'), pub_ok, cnt)
        return best
    best = pick([prod.get('asin') for prod in prods], None)
    misses_ = rw_json(TWIN_WEB_FILE) or {}
    if not best and other_store and time.time() - float(misses_.get(m['asin']) or 0) < 180 * 86400:
        logging.info(f"        ℹ️ No twin of {m['asin']} on {domain} (its web search found none before): {m.get('domain')} listing kept")
    elif not best and other_store:
        # user 2026-11-17: the web search is the last resort - ONE request per book, a miss is remembered (180 days), then the other store is fine
        # realistic new-books test 2026-11-17: audible.com's API search does not list some US editions at all ('The Golden Fool'
        # B00BFF4B6I, 'Blood of Dragons' B07BB3D7CR - the UK hit was kept); the store's web search does. Same strict checks.
        # 2026-11-17: with the script's full browser headers (Sec-Fetch-*, Upgrade-Insecure-Requests) audible.com serves another result
        # list WITHOUT these editions; a plain UA + language finds them (9/9 tries). overrideBaseCountry: results of the store, not of the
        # server's country. Own request (fetch_url's headers are used by every other page fetch and stay unchanged).
        soup_, page_ = None, ''
        throttle('audible_web')
        try:
            r_ = requests.get(f"https://{domain}/search", params={"keywords": f"{m['title']} {m['authors'][0]}", "ipRedirectOverride": "true", "overrideBaseCountry": "true"},
                              headers={"User-Agent": FIXED_USER_AGENT_WEB, "Accept-Language": get_headers(domain)['Accept-Language']}, timeout=20)
            if r_.status_code == 200: page_ = r_.text; soup_ = True
        except requests.RequestException: pass
        web_ = list(dict.fromkeys(re.findall(r'data-asin="([A-Z0-9]{10})"', page_) + re.findall(r'/pd/[^/"?]+/([A-Z0-9]{10})', page_)))
        if web_: best = pick(web_[:20], None)
        if best: logging.info(f"        🔎 {domain} API search does not list this edition - found via the store's web search")
        elif soup_ is not None and not DRY_RUN:  # a failed request (None) is no miss: tried again next time
            with IO_LOCK: misses_ = rw_json(TWIN_WEB_FILE) or {}; misses_[m['asin']] = int(time.time()); rw_json(TWIN_WEB_FILE, misses_)
    if not best: return None
    return best[0], f"same recording as {m['asin']} ({m.get('domain')}): {'preferred store ' + domain if other_store else ''}{' + ' if other_store and best[2] else ''}{'ABS publisher+year' if best[2] else ''}"
REVIEW_FILE = os.path.join(SCRIPT_DIR, 'review_queue.json')

DRY_REVIEW = []  # F90: review entries of a TEST run (in memory only)

def add_review(key, title, kind, candidate, reason, evidence=None, ctx=None):
    """Uncertain automatic decision: nothing is written, the user decides in the review list (review_queue.json)."""
    # code loop 2026-11-30 (F90): a TEST run adds / reopens no entry in review_queue.json (rule of 2026-11-26, so far only in chapter_check:
    # a dry run's entry reached the chain via review.json; 'End of the World ...' and 'Great Cleric 5' came from test runs). The entries of
    # a test run live in memory only (DRY_REVIEW) - group_confirm still sees them, so the test run shows what a real run would do
    if DRY_RUN:
        with IO_LOCK:
            if not any(x['key'] == key and x['kind'] == kind and x['candidate'] == candidate for x in DRY_REVIEW):
                DRY_REVIEW.append({'key': key, 'title': title, 'kind': kind, 'candidate': candidate, 'reason': reason, 'evidence': evidence or [],
                                   'run': RUN_ID, 'status': 'open', **({'ctx': ctx} if ctx else {})})
        return
    with IO_LOCK: return _add_review(key, title, kind, candidate, reason, evidence, ctx)

def _add_review(key, title, kind, candidate, reason, evidence=None, ctx=None):
    decided = rw_json(os.path.join(SCRIPT_DIR, 'review_decisions.json')) or {}
    if f"{kind}|{key}|{candidate}" in decided: return  # user already decided (accepted or rejected)
    q = rw_json(REVIEW_FILE) or []
    if not isinstance(q, list): q = []
    for x in q:
        if x.get('key') == key and x.get('kind') == kind and x.get('candidate') == candidate:
            if x.get('status') == 'obsolete':  # it was gone and is true again (2026-11-26 'Forever Peace': a second file swap stayed off the list)
                x.update(status='open', reason=reason, evidence=evidence or [], run=RUN_ID, seen=RUN_ID, reopened=datetime.now(timezone.utc).isoformat(timespec='seconds'))
                x.pop('obsolete_run', None); x.pop('obsolete_reason', None)
                if ctx: x['ctx'] = ctx
                rw_json(REVIEW_FILE, q); return
            if x.get('status', 'open') == 'open':
                x['seen'] = RUN_ID  # still true in this run (review_sweep keeps it)
                if ctx: x['ctx'], x['run'] = ctx, RUN_ID  # refresh the context for group_confirm()
                rw_json(REVIEW_FILE, q)
            return
    q.append({'key': key, 'title': title, 'kind': kind, 'candidate': candidate, 'reason': reason, 'evidence': evidence or [],
              'run': RUN_ID, 'created_run': RUN_ID, 'ts': datetime.now(timezone.utc).isoformat(timespec='seconds'), 'status': 'open'})
    if ctx: q[-1]['ctx'] = ctx
    rw_json(REVIEW_FILE, q)

def review_sweep(key, kinds, chapters_written=False):
    """Open review entries of this book that this run did NOT raise again are obsolete (the book was fixed, locked or changed since - the
    list kept 66 entries of which most were long done, 2026-11-08). Only for the kinds this run really checked; not in a test run."""
    if DRY_RUN: return
    with IO_LOCK:
        q = rw_json(REVIEW_FILE) or []
        n = 0
        for x in q if isinstance(q, list) else []:
            if x.get('key') == key and x.get('kind') in kinds and x.get('status', 'open') == 'open' and RUN_ID not in (x.get('seen'), x.get('run')):
                # F403 (round 34): 'the audio file was replaced, its chapters shifted' goes only when this run WROTE chapters (or the chapter
                # check settles it) - the book has its old, shifted chapters, so 'more than one chapter' closed it silently (Dragonflight)
                if x.get('kind') == 'chapters' and x.get('candidate') == 'replaced_file' and not chapters_written: continue
                x['status'], x['obsolete_run'] = 'obsolete', RUN_ID; n += 1
        if n:
            rw_json(REVIEW_FILE, q)
            logging.info(f"      -> 🧹 {n} review entr{'y' if n == 1 else 'ies'} of this book no longer apply (removed from the review list)")

def review_drop_applied(lib_id, items):
    """Open review entries whose proposal ABS already has (audit 2026-11-28: 9 'authors' entries - War of the Spider Queen, Celeste Academy -
    stayed open for weeks after the authors were set, the books were not re-checked since): obsolete. Compared with the library listing
    of every run; title / authors / ISBN / ASIN proposals only."""
    if DRY_RUN or not items: return 0
    cur = {f"{lib_id}_{it.get('id')}": (it.get('media') or {}).get('metadata') or {} for it in items}
    people = lambda v: {k for x in str(v or '').split(',') if x.strip() and (k := name_key(x))}  # F96: no empty key
    same = {'authors': lambda c, md: bool(people(c)) and people(c) == people(md.get('authorName')),
            'title': lambda c, md: bool(normalize_title_text(c)) and normalize_title_text(c) == normalize_title_text(md.get('title') or ''),
            'isbn': lambda c, md: bool(normalize_isbn(c)) and normalize_isbn(c) == normalize_isbn(md.get('isbn')),
            'asin': lambda c, md: bool(c) and str(c).strip().upper() == str(md.get('asin') or '').strip().upper()}
    with IO_LOCK:
        q = rw_json(REVIEW_FILE) or []
        n = 0
        for x in q if isinstance(q, list) else []:
            md = cur.get(x.get('key'))
            if md is None or x.get('status', 'open') != 'open' or x.get('kind') not in same or not x.get('candidate'): continue
            if same[x['kind']](x['candidate'], md):
                x['status'], x['obsolete_run'], x['obsolete_reason'] = 'obsolete', RUN_ID, 'the proposal is in ABS already'; n += 1
        if n: rw_json(REVIEW_FILE, q)
    return n

def review_drop_missing(keys, why='the book is no longer in ABS'):
    """Open review entries of books deleted in ABS are obsolete (2026-11-25: Sapiens / Homo Deus stayed on the list for days)."""
    keys = set(keys)
    if DRY_RUN or not keys: return 0
    with IO_LOCK:  # F216 (parallel review round 2): their redownload orders too - the chain kept an order for a book that is gone
        rd_ = rw_json(REDOWNLOAD_FILE) or {}
        if isinstance(rd_, dict) and (gone_ := [k for k in keys if k in rd_]):
            for k in gone_: rd_.pop(k, None)
            rw_json(REDOWNLOAD_FILE, rd_)
    with IO_LOCK:
        q = rw_json(REVIEW_FILE) or []
        n = 0
        for x in q if isinstance(q, list) else []:
            if x.get('key') in keys and x.get('status', 'open') == 'open':
                x['status'], x['obsolete_run'], x['obsolete_reason'] = 'obsolete', RUN_ID, why; n += 1
        if n: rw_json(REVIEW_FILE, q)
    return n

def group_confirm():
    """Several ABS books with the SAME title (>= 3) whose candidates each match runtime (to the minute) and narrator and are DIFFERENT volumes
    of ONE Audible series (distinct numbers; where ABS names the same series its number agrees) confirm each other: the shared ABS title is a
    series/collection name, not a book title ('Realms of War' = War of the Spider Queen 1-6). The books get the candidate ASIN and the Audible title.
    Respects lock_asin / lock_title; every change is journaled."""
    q = rw_json(REVIEW_FILE) or []
    if not isinstance(q, list): return
    if DRY_RUN: q = q + list(DRY_REVIEW)  # F90: a test run's entries are in memory
    groups = {}
    for e in q:
        c = e.get('ctx') or {}
        if e.get('run') == RUN_ID and e.get('status') == 'open' and e.get('kind') in ('asin', 'title') and c.get('cand_asin'):
            groups.setdefault(normalize_title_text(e.get('title') or ''), {}).setdefault(e['key'], []).append(e)
    changed = False
    for gtitle, members in groups.items():
        if not gtitle or len(members) < 3: continue
        asins = {k: es[0]['ctx']['cand_asin'] for k, es in members.items()}
        if len(set(asins.values())) != len(asins): continue  # two books, one candidate: not a group of different volumes
        if any(ASIN_OWNERS.get(a, set()) - {k} for k, a in asins.items()): continue
        data = {k: get_audible_data(a, members[k][0]['ctx'].get('lang')) for k, a in asins.items()}
        if any(not isinstance(d, dict) or not d.get('title_raw') for d in data.values()): continue
        pairs = {k: dict(_series_pairs((d.get('meta_raw') or {}).get('series'))) for k, d in data.items()}
        common = set.intersection(*(set(p) for p in pairs.values())) if pairs else set()
        good = None
        for sk in sorted(common):
            nums = [pairs[k][sk] for k in members]
            if any(n is None for n in nums) or len(set(nums)) != len(nums): continue
            if all(not (an is not None and an != pairs[k][sk]) for k, es in members.items() for ak, an in es[0]['ctx'].get('abs_series', []) if ak == sk):
                good = sk; break
        if not good: continue
        logging.info(f"  🧩 Group confirmation: {len(members)} books titled '{gtitle}' are volumes {sorted(pairs[k][good] for k in members)} of ONE Audible series ('{good}'), each with runtime to the minute + narrator.")
        for k, es in members.items():
            c, d, asin_ = es[0]['ctx'], data[k], asins[k]
            tags_ = set(c.get('tags') or [])
            updates, old = {}, {}
            # code loop 2026-12-02 (F166): 'old' was always None - undo then CLEARED an ASIN the book had before instead of restoring it
            if any(e['kind'] == 'asin' for e in es) and 'lock_asin' not in tags_: updates['asin'], old['asin'] = asin_, c.get('abs_asin')
            if 'lock_title' not in tags_ and d.get('title_raw') and d['title_raw'] != es[0]['title']: updates['title'], old['title'] = d['title_raw'], es[0]['title']
            if updates and abs_update(c['iid'], k, es[0]['title'], updates, old, 'group_confirm'):
                if 'asin' in updates: ASIN_OWNERS.setdefault(asin_, set()).add(k)
                logging.info(f"     💾 {es[0]['title']} -> {', '.join(f'{f}: {v}' for f, v in updates.items())}{' (DRY_RUN)' if DRY_RUN else ''}")
            for e in es: e['status'], e['resolved_by'] = 'auto_accepted', 'group_confirm'
            changed = True
    if changed and not DRY_RUN: rw_json(REVIEW_FILE, q)

def roman(n):
    out = ""
    for v, s in ((1000, "m"), (900, "cm"), (500, "d"), (400, "cd"), (100, "c"), (90, "xc"), (50, "l"), (40, "xl"), (10, "x"), (9, "ix"), (5, "v"), (4, "iv"), (1, "i")):
        while n >= v: out += s; n -= v
    return out

def series_prefixed_title(abs_title, found_title, abs_series):
    """'Grand Design' (series '12 Miles Below' #3) <-> '12 Miles Below III: Grand Design': Audible title = ABS series name + volume number
    (arabic, roman or 'Book N') + ABS title."""
    na, nf = normalize_title_text(abs_title), normalize_title_text(found_title)
    if not na or not nf.endswith(" " + na): return False
    prefix = nf[:-len(na)].strip()
    for s in abs_series or []:
        name = normalize_title_text(re.sub(r"(?i)\s+series$", "", s.get("name") or ""))
        try: num = float(s.get("sequence")); nums = {str(int(num))} | ({roman(int(num))} if num.is_integer() and 0 < num < 4000 else set())
        except (TypeError, ValueError): nums = set()
        if name and nums and prefix in {f"{name} {n}" for n in nums}: return True
    return False

def search_audible_api(title, authors_list, duration, lang, raw_title=None, required_lang=None, strict=False,
                       only_domain=None, narrators=None, abs_series=None, extra_candidates=None, only_extra=False, only_queries=None):
    """Find an ASIN via the Audible catalog search API. Every candidate is verified by loading
    the product (title, author, runtime). Returns the ASIN, None (no match) or False (API error)."""
    narrators = [n for n in (narrators or []) if not any(same_person_name(n, a) for a in (authors_list or []))]  # an ABS "narrator" equal to the author is a data error, not evidence
    # F430: ABS names only a cast placeholder (folder '{Full Cast}') - judged per candidate below
    cast_ph_ = bool(narrators) and all(name_key(n) in NARR_CAST_PH for n in narrators if n)
    # F437: a real narrator name for the narrator queries (an inexact listing waits for them)
    narr_real_ = bool(narrators and narrators[0] and name_key(narrators[0]) not in NARR_PLACEHOLDERS)
    prim_auth = authors_list[0] if authors_list else ""
    short = re.split(r'\s*[:(]\s*|\s+-\s+', title)[0].strip()  # 'Dragon's Kin: Dragonriders of Pern, Book 16' -> 'Dragon's Kin'
    queries = [{"keywords": f"{title} {prim_auth}".strip()}]
    title_first = bool(extract_volume(title))
    if title_first: queries.insert(0, {"title": title})  # numbered title: the exact-title query first (keyword queries return the OTHER volumes and the loop stops after 4 candidates)
    if prim_auth: queries.append({"title": title, "author": prim_auth})
    if short and short != title and (len(short) >= 4 or (prim_auth and len(short) >= 2)):  # 'WAR' + author is precise enough (batch 80)
        queries.append({"title": short, "author": prim_auth} if prim_auth else {"keywords": short})
    if raw_title and raw_title != title: queries.append({"keywords": raw_title})
    queries.append({"keywords": title})
    if narrators and narrators[0]: queries.append({"keywords": f"{title} {prim_auth} {narrators[0]}".strip()})  # generic titles ('The Prince'): the narrator surfaces the right recording
    nq = {"author": prim_auth, "narrator": narrators[0], "num_results": 20} if (narrators and narrators[0] and prim_auth) else None  # last resort only (see end of function)
    nq2 = {"keywords": title, "narrator": narrators[0], "num_results": 20} if (narrators and narrators[0]) else None
    if only_queries: queries, title_first = list(only_queries), False
    LAST_SEARCH['related'] = None
    if LOOKUP_HITS.get('audible') == -1: LOOKUP_HITS['audible'] = 0  # F365: the first counting search of this book starts now
    if not only_queries: LAST_SEARCH['weak'] = None
    api_ok = False
    near_pick = None  # accepted only via 'same narrator, runtime inside tolerance'; used if no candidate with exact runtime follows
    best_pick = None  # accepted with an INEXACT title: keep looking, a later candidate may match the title exactly ('The Wild Robot' vs '...: Booktrack Edition')
    pending_pick = None  # exact title accepted WITHOUT publisher+year although ABS knows both: keep looking for a re-release that matches (2020 vs 2023 listing of the same recording)
    inexact_pick = None  # F437: exact title, runtime 2-10 min off - the narrator queries may hold the listing of this exact file
    if only_extra: queries = []  # series-listing path: no search queries, only the given candidates
    domains = [only_domain] if only_domain else search_domains(required_lang or lang)
    if only_extra: domains = domains[:1]
    for domain in domains:
        host, candidates = AUDIBLE_API_HOSTS[domain], list(extra_candidates or [])
        for qi, q in enumerate(queries):
            throttle('audible_api', host)
            try:
                r = requests.get(f"https://{host}/1.0/catalog/products", params={"num_results": 5, **q, "response_groups": "product_attrs"},
                                 headers={"User-Agent": FIXED_USER_AGENT, "Accept": "application/json"}, timeout=15)
                if r.status_code == 429: raise RateLimitException(f"HTTP 429 on {host} (API search)", True)
                if r.status_code != 200: LOOKUP_HITS['audible'] = None; continue
                api_ok = True
                if LOOKUP_HITS.get('audible') is not None: LOOKUP_HITS['audible'] += len(r.json().get('products') or [])
                logging.debug(f"        search {host} {q}: {len(r.json().get('products') or [])} results")
                for prod in r.json().get('products') or []:
                    if only_queries and duration and prod.get("runtime_length_min") and abs(prod["runtime_length_min"] * 60 - duration) > max(600, 0.1 * duration): continue  # last resort: only candidates with a plausible runtime are fetched
                    if prod.get('asin') and prod['asin'] not in candidates: candidates.append(prod['asin'])
            except (requests.RequestException, ValueError) as e:
                LOOKUP_HITS['audible'] = None  # no answer: unknown, never 'not on Audible'
                logging.warning(f"        🌐 Audible API search failed ({host}): {type(e).__name__}")
            if len(candidates) >= 4 and not (title_first and qi == 0): break  # the prepended exact-title query never ends the loop alone (it returns other volumes for 'Renegades of Pern: ..., Book 10')
        if not candidates and not only_extra: logging.info(f"        ↪️ No search results on {domain} ({len(queries)} queries)")
        # series-listing candidates are all checked (closest runtime first); the hits of the search queries are appended AFTER them and get
        # their own room (otherwise a long series listing cuts them off: the .de hit of a German volume was never looked at)
        to_check = candidates[:len(extra_candidates or []) + max(6, 12 if only_queries else 0)]
        aud_prefetch_asins(host, [c_ for c_ in to_check if (host, c_) not in AUD_PREFETCH])  # speed 2026-11-15: one request, not one per candidate
        for cand in to_check:
            p = get_audible_api(cand, domain)
            owners_ = (ASIN_OWNERS.get(cand, set()) - {SEARCH_CTX['key']}) if SEARCH_CTX.get('key') else set()
            if owners_ and isinstance(p, dict) and p.get('runtime_sec') and not any(KEY_DUR.get(o) and abs(KEY_DUR[o] - p['runtime_sec']) <= 120 for o in owners_):
                # another library book owns it but does NOT match its runtime (that owner's ASIN is probably wrong): keep searching.
                # An owner WITH the same runtime = duplicate recording in the library: the candidate goes on and the caller refuses it (review list).
                logging.info(f"        ↪️ Skipped [{cand}] (ASIN belongs to another library book whose runtime differs)"); continue
            if not isinstance(p, dict): continue
            cand_lang = map_language((p.get('meta_raw') or {}).get('language'))
            if required_lang and cand_lang and cand_lang != required_lang:
                logging.info(f"        ↪️ Rejected '{p.get('title_raw')}' [{cand}] (language {cand_lang}, need {required_lang})")
                continue
            if cand_lang and not book_lang_allowed(cand_lang):
                logging.info(f"        ↪️ Rejected '{p.get('title_raw')}' [{cand}] (language {cand_lang}: not one of your book languages)")
                continue
            found_title = p.get('title_raw') or ''
            t_score = search_match_score(title, found_title, p.get('subtitle_raw'))
            narr_in_title = False
            if t_score < 0.95:
                # new-books test 2026-11-16: file-name titles carry the narrator / author / bitrate ('Red Rising - Tim Gerard Reynolds -
                # 64kbps', 'He Who Fights with Monsters 7 Shirtaloon'): compared without the CANDIDATE's own people names and file junk.
                # A narrator named in the title is narrator evidence.
                t_clean, hit_ = strip_title_junk(title, list(p.get('authors_raw') or []) + list(p.get('narrators_raw') or []))
                if t_clean and t_clean != title and len(normalize_title_text(t_clean)) >= 3:
                    s2_ = search_match_score(t_clean, found_title, p.get('subtitle_raw'))
                    if s2_ > t_score:
                        t_score = s2_; narr_in_title = bool(hit_ & set(p.get('narrators_raw') or []))
            if t_score < 0.85 and p.get('subtitle_raw') and len(normalize_title_text(title).split()) >= 3 \
                    and normalize_title_text(title) == normalize_title_text(p['subtitle_raw']):
                t_score = 0.9  # ABS title = Audible SUBTITLE ('The Half-Elf Demigod Part I' = 'Overlord, Vol. 15', 2026-11-15)
            if t_score < 0.85 and abs_series:  # 'Bloodline' vs 'Bloodline: The Root of All Evil': the extension is exactly ABS's own series name
                na, nf = normalize_title_text(title), normalize_title_text(found_title)
                rest = nf[len(na):].strip() if nf.startswith(na + ' ') else ''
                if rest and rest in {normalize_title_text(re.sub(r'(?i)\s+series$', '', s.get('name') or '')) for s in abs_series}: t_score = 0.85
            if t_score < 0.85 and abs_series and series_prefixed_title(title, found_title, abs_series): t_score = 0.9
            for sep_ in (':', ' - '):  # 'Dragon Harper: Dragonriders of Pern, Book 19' vs 'Dragon Harper'
                # F433 (shadow test 2026-12-03): a book FOLDER title writes that tail with ' - ' ('Dragon Harper - Dragonriders of Pern, Book 19'
                # scored 0.52, 'Dragonheart - Anne McCaffrey's Dragonriders of Pern' 0.76): the same rule. A tail without a number must name
                # one of the candidate's own series (2+ words)
                if t_score >= 0.85 or sep_ not in (title or ''): continue
                head_, tail_ = title.split(sep_, 1)
                if normalize_title_text(head_) != normalize_title_text(found_title): continue
                mv = RE_VOL.search(tail_)
                c_ser_ = (p.get('meta_raw') or {}).get('series')
                if mv and any(cn is not None and cn == float(mv.group(1)) for _, cn in _series_pairs(c_ser_)):
                    t_score = 0.85  # tail = series info + a volume number that equals the candidate's series number
                elif not mv and not extract_volume(tail_) and any(
                        len(sn_.split()) >= 2 and f" {sn_} " in f" {normalize_title_text(tail_)} "
                        for sn_ in (normalize_title_text(re.sub(r'(?i)\s+series$', '', x.get('name') or x.get('title') or '')) for x in (c_ser_ or []))):
                    t_score = 0.85
            if t_score < 0.85 and abs_series and ':' in found_title:
                # F433: Audible 'The Remaining: Fractured' for the folder title 'Fractured' (series 'The Remaining' #4, scored 0.56) - Audible's
                # title = the book's own series name + ': ' + the ABS title, and the candidate holds the same number in that series
                fh_, ft_ = found_title.split(':', 1)
                own_ = {normalize_title_text(re.sub(r'(?i)\s+series$', '', s.get('name') or '')) for s in abs_series} - {''}
                if normalize_title_text(ft_) == normalize_title_text(title) and normalize_title_text(fh_) in own_ and any(
                        an is not None and cn is not None and an == cn and (ak == ck or difflib.SequenceMatcher(None, ak, ck).ratio() >= 0.9)
                        for ak, an in _series_pairs(abs_series) for ck, cn in _series_pairs((p.get('meta_raw') or {}).get('series'))):
                    t_score = 0.85
            if t_score < 0.85 and (mm := re.match(r'^(.*?)\s*#?\s*(\d{1,2})\s*$', title or '')):  # arabic number in ABS = roman numeral on Audible
                stem, num_, nf_all = normalize_title_text(mm.group(1)), int(mm.group(2)), normalize_title_text(found_title)
                nxt = nf_all[len(stem) + 1:].split()[:1] if stem and nf_all.startswith(stem + ' ') else []
                if nxt and nxt[0] in (roman(num_), str(num_)): t_score = 0.85
            if t_score < 0.85 and abs_series:
                na_, nf_ = normalize_title_text(title), normalize_title_text(found_title)
                if na_ and nf_.startswith(na_ + ' ') and series_number_hit(abs_series, (p.get('meta_raw') or {}).get('series')): t_score = 0.85  # ABS title = start of the Audible title + same series number
            f_nums, t_nums = volume_of(found_title, p.get('subtitle_raw')), extract_volume(title)
            seq_nums = {str(int(float(s.get('sequence')))) for s in (abs_series or []) if re.fullmatch(r'\d+(\.0)?', str(s.get('sequence') or ''))}
            self_inconsistent = bool(seq_nums & f_nums and duration and p.get('runtime_sec') and abs(duration - p['runtime_sec']) <= 120
                                     and {_k_ for n in (narrators or []) if n and (_k_ := name_key(n))} & {_k_ for n in (p.get('narrators_raw') or []) if n and (_k_ := name_key(n))})
            if only_extra and abs_series and t_score < 0.99:
                # series-listing candidates also come from LOOSELY named series ('Terrifying Towns: Ghoulsboro' #3 for ABS 'Terrifying Towns:
                # Haunted Hollow' #1, same runtime by chance - batch 79): without an exact title the candidate must be IN the ABS series
                from abs_series import series_key as _skl
                abs_k = {_skl(x.get('name') or '') for x in abs_series if x.get('name')}
                nk_ = lambda xs: {_k_ for n in (xs or []) if n and (_k_ := name_key(n))}
                same_rec_ = bool(duration and p.get('runtime_sec') and abs(duration - p['runtime_sec']) <= 120 and nk_(narrators) & nk_(p.get('narrators_raw')))
                if not same_rec_ and not abs_k & {_skl(x.get('name') or '') for x in ((p.get('meta_raw') or {}).get('series') or [])}:
                    # (the same recording - runtime 2 min AND a shared narrator - may sit in an Audible series named otherwise: House Harkonnen)
                    logging.info(f"        ↪️ Rejected '{found_title}' [{cand}] (series listing: not in the book's series)"); continue
            # 'Part 2', 'Teil 2' and '(1 of 2)' (dramatized adaptations in two parts, batch 106): the brackets are dropped by the title normalisation
            part_ = lambda t: set(re.findall(r'(?i)\b(?:part|pt\.?|teil)\s*(\d+)\b', t or '')) | set(re.findall(r'(?i)\((\d+)\s+(?:of|von)\s+\d+\)', t or ''))
            if part_(title) and part_(found_title) and not part_(title) & part_(found_title):
                # 'The Desert Prince (Part 1 of 3)' vs '(Part 2 of 3)': the title normalisation drops the brackets, the part number decides
                logging.info(f"        ↪️ Rejected '{found_title}' [{cand}] (part {','.join(sorted(part_(found_title)))} vs {','.join(sorted(part_(title)))})")
                continue
            if f_nums and t_nums and not f_nums & t_nums and not self_inconsistent:  # different volume: never the same book (unless ABS contradicts itself and runtime + narrator agree)
                logging.info(f"        ↪️ Rejected '{found_title}' [{cand}] (volume {','.join(sorted(f_nums))} vs {','.join(sorted(t_nums))})")
                continue
            # (review idea 'not for the same recording' NOT taken: volumes of one series share narrator and runtime - Konosuba 12 vs 1)
            if not self_inconsistent and (ovc_ := own_volume_conflict(title, found_title, abs_series, (p.get('meta_raw') or {}).get('series'), SEARCH_CTX.get('folder_num'))):
                # F414 (shadow test): the title has no number, the book folder / ABS series does ('Konosuba' #12 vs 'Konosuba ..., Vol. 1')
                logging.info(f"        ↪️ Rejected '{found_title}' [{cand}] (volume {','.join(sorted(ovc_[0]))} vs the book's own number {','.join(sorted(ovc_[1]))})")
                continue
            dup_resolved = False
            if series_seq_conflict(abs_series, (p.get('meta_raw') or {}).get('series')) \
                    and not part_scheme_number(title, found_title, (p.get('meta_raw') or {}).get('series')):  # ABS and Audible number the same series differently
                # Exception: two ABS books claim the same ASIN (one ABS number must be wrong) and this sibling product matches the file
                # length to the minute -> the runtime decides, not the (unreliable) ABS series number.
                exact_rt = bool(duration and p.get('runtime_sec') and abs(duration - p['runtime_sec']) <= 120)
                # NOTE 2026-11-08: 'same title + runtime ±2 min + narrator' is NOT enough to ignore the ABS number - The Hunter's Code
                # 1 and 2 share title and narrator and differ by 2 minutes (regress reg_syn_21). Do not add that exception again.
                same_rec = exact_rt and normalize_title_text(title) == normalize_title_text(found_title) and bool(
                    {_k_ for n in (narrators or []) if n and (_k_ := name_key(n))} & {_k_ for n in (p.get('narrators_raw') or []) if n and (_k_ := name_key(n))})
                proven = abs_number_disproved(abs_series, cand, found_title, (p.get('meta_raw') or {}).get('series'), host) if same_rec else None
                if proven:
                    fixed_ = {k_: v_ for k_, v_ in proven.items() if v_ is not None}  # F415: None = the folder's own number, kept
                    fx_ = SEARCH_CTX.get('seq_fix') or {}; fx_[cand] = fixed_; SEARCH_CTX['seq_fix'] = fx_  # used only if THIS candidate becomes the ASIN
                    if fixed_:
                        logging.info(f"        🔢 '{found_title}' [{cand}]: ABS series number is provably wrong (Audible's series list has this book at "
                                     f"{', '.join(f'#{v}' for v in fixed_.values())}, the ABS number belongs to another title) - number corrected later")
                    else:
                        logging.info(f"        🔢 '{found_title}' [{cand}]: this book by Audible's series list; the ABS number is the book folder's own number - kept")
                if not ((SEARCH_CTX.get('dup_claim') and exact_rt) or proven):
                    logging.info(f"        ↪️ Rejected '{found_title}' [{cand}] (series number differs from ABS)")
                    continue
                dup_resolved = True
            auth_ok = match_author(authors_list, ", ".join(p.get('authors_raw') or []))
            dur_ok = bool(duration and p.get('runtime_sec') and abs(duration - p['runtime_sec']) < 600)
            dur_conflict = bool(duration and p.get('runtime_sec') and not dur_ok)
            a_narr, c_narr = narr_keys(narrators), narr_keys(p.get('narrators_raw'))
            # F430 (shadow test 2026-12-03: Anathem / Crooked Kingdom stayed 'weak evidence' with title, author and runtime to 2 min; Once Upon a
            # Time in the North took David Harewood's solo reading): ABS 'Full Cast' / 'Various' ONLY is narrator evidence when the candidate lists
            # 4+ people or a cast placeholder itself, and a conflict when it lists exactly one other person (a solo reading of the book)
            c_ppl_ = [n for n in (p.get('narrators_raw') or []) if n and name_key(n) not in NARR_PLACEHOLDERS]
            c_cast_ = any(n and name_key(n) in NARR_CAST_PH for n in (p.get('narrators_raw') or []))
            cast_hit_ = bool(cast_ph_ and not a_narr and (len(c_ppl_) >= 4 or c_cast_))
            cast_conflict_ = bool(cast_ph_ and not a_narr and len(c_ppl_) == 1 and not c_cast_
                                  and not any(same_person_name(c_ppl_[0], a_) for a_ in (authors_list or [])))  # review: the author reading is no solo reader of another recording
            # Same book, possibly another recording (runtime/narrator differ): remembered as a ratings-only fallback
            rel_dur_ok = not (duration and p.get('runtime_sec')) or abs(duration - p['runtime_sec']) <= max(2700, 0.25 * duration)
            if t_score >= 0.85 and auth_ok and int(p.get('count') or 0) > 0 and rel_dur_ok and is_boxset_title(found_title) == is_boxset_title(title) \
                    and not (a_narr and c_narr and not a_narr & c_narr) \
                    and (not series_seq_unconfirmed(abs_series, (p.get("meta_raw") or {}).get("series"))
                         or (t_score >= 0.99 and any(an is not None and cn is not None and an == cn and an >= 2  # exact title + same number, series named differently
                                                     for _, an in _series_pairs(abs_series) for _, cn in _series_pairs((p.get("meta_raw") or {}).get("series"))))):
                # F299 (parallel review round 6): without a runtime the 'closest' edition was the SHORTEST (a GraphicAudio half 'Part 1 of 2'):
                # then the most rated listing, never a split part
                rel, diff = LAST_SEARCH['related'], (abs(duration - (p.get('runtime_sec') or 0)) if duration else -int(p.get('count') or 0))
                if not duration and re.search(r'(?i)\(part \d+ of \d+\)', found_title or ''): diff = None
                pl_ = map_language((p.get('meta_raw') or {}).get('language')) if (p.get('meta_raw') or {}).get('language') else None
                if diff is not None and (rel is None or diff < rel['_diff']) and not (lang and pl_ and book_lang_allowed(lang) and pl_ != map_language(lang)):
                    LAST_SEARCH['related'] = dict(p, _diff=diff)  # F262: never the ratings of an edition in another language
            # Author written in another script (ABS 'Rifujin na Magonote' vs Audible '理不尽な孫の手'): no contradiction if narrator and runtime (+-2 min) agree
            if not auth_ok and a_narr and c_narr and a_narr & c_narr and duration and p.get('runtime_sec') and abs(duration - p['runtime_sec']) <= 120:
                cand_auth = ", ".join(p.get('authors_raw') or [])
                if re.search(r'[^\x00-ɏ]', cand_auth) and not any(re.search(r'[^\x00-ɏ]', a) for a in authors_list):
                    auth_ok = True
                    logging.info(f"        ℹ️ Author '{cand_auth}' is written in another script; narrator and runtime agree, so it is not treated as a mismatch")
            # author and narrator swapped in ABS (file tags: Overlord 13 had the narrator as author and the author as narrator, round 5):
            # the ABS narrator is the candidate's author AND the ABS author its narrator -> one recording, roles crossed
            swapped_ = bool(a_narr and c_narr and narr_keys(p.get('authors_raw')) & a_narr and narr_keys(authors_list) & c_narr)
            if swapped_:
                auth_ok = True
                logging.info(f"        ℹ️ '{found_title}' [{cand}]: author and narrator are swapped in ABS - the roles match crosswise")
            # no ABS narrator and the ABS AUTHOR is the candidate's narrator (file tags: 'Of Empires and Dust' artist = Derek Perkins,
            # 2026-11-15) with the runtime to 2 min: one recording, the author field holds the narrator
            # (the searched narrators may come from the book folder = the same person: no contradiction either)
            narr_as_author = bool(not swapped_ and c_narr and narr_keys(authors_list) and narr_keys(authors_list) <= c_narr
                                  and not narr_keys(authors_list) & narr_keys(p.get('authors_raw'))
                                  and (not a_narr or a_narr <= c_narr or a_narr & narr_keys(p.get('authors_raw')))
                                  and duration and p.get('runtime_sec') and abs(duration - p['runtime_sec']) <= 120)
            if narr_as_author:
                auth_ok = True
                logging.info(f"        ℹ️ '{found_title}' [{cand}]: the ABS author is this recording's narrator (file tags) - runtime agrees")
            if a_narr and c_narr and not a_narr & c_narr and not swapped_:  # other recording (e.g. UK vs US narrator): known and different narrators veto the hit, with or without an existing ASIN
                logging.info(f"        ↪️ Rejected '{found_title}' [{cand}] (narrator {', '.join(p.get('narrators_raw') or [])} differs)")
                continue
            if cast_conflict_:  # F430: one reader vs the folder's full cast = another recording
                logging.info(f"        ↪️ Rejected '{found_title}' [{cand}] (one reader, {c_ppl_[0]}; the book is a full-cast recording)")
                continue
            # same narrator + runtime inside the library tolerance (15 % / 20 min): same recording, ABS file just differs a little
            dur_near_n = bool(duration and p.get("runtime_sec") and not runtime_mismatch(duration, p["runtime_sec"]) and a_narr and c_narr and a_narr & c_narr)
            na_w, nf_w = set(normalize_title_text(title).split()), set(normalize_title_text(found_title).split())
            exact_rt = bool(duration and p.get('runtime_sec') and abs(duration - p['runtime_sec']) <= 120)
            if duration and p.get('runtime_sec') and not exact_rt and (SEARCH_CTX.get('need_exact_rt') or title_shared(SEARCH_CTX.get('key'), title, p['runtime_sec'])):
                logging.info(f"        ↪️ Rejected '{found_title}' [{cand}] ({SEARCH_CTX.get('exact_why') or 'the ABS title is shared by several library books'}: runtime must match to ±2 min, "
                             f"differs by {abs(duration - p['runtime_sec']) / 60:.0f} min)")
                continue
            ser_same = any(an is not None and cn is not None and an == cn and (ak == ck or difflib.SequenceMatcher(None, ak, ck).ratio() >= 0.9)
                           for ak, an in _series_pairs(abs_series) for ck, cn in _series_pairs((p.get('meta_raw') or {}).get('series')))
            if t_score < 0.85 and auth_ok and exact_rt and a_narr and c_narr and a_narr & c_narr and ser_same and not (LAST_SEARCH.get('weak') or {}).get('series_ok'):
                # 'Oathbound Healer' = 'Beneath the Dragoneye Moons' #1: author, narrator, runtime to 2 min, series AND number agree - only the title is
                # another one. LAST resort (the caller takes it only if the normal search found nothing: an exact-title listing of the same recording wins)
                LAST_SEARCH['weak'] = {'asin': cand, 'title': found_title, 'title_score': round(t_score, 2), 'author_ok': True, 'series_ok': True, 'domain': domain,
                                       'runtime_sec': p['runtime_sec'], 'narrators': p.get('narrators_raw') or [], 'authors': p.get('authors_raw') or [],
                                       'lang': (p.get('meta_raw') or {}).get('language'),
                                       'cand': {'title': found_title, 'authors': p.get('authors_raw') or [], 'narrators': p.get('narrators_raw') or [], 'runtime_min': round(p['runtime_sec'] / 60),
                                                'series': [f"{n} #{q}" if q else n for n, q in ((x.get('name') or x.get('title'), x.get('part') or x.get('sequence')) for x in ((p.get('meta_raw') or {}).get('series') or []))], 'store': domain}}
                logging.info(f"        ↪️ '{found_title}' [{cand}]: title differs, but author, narrator, runtime (±2 min) and series number agree - kept as last resort")
                continue
            if (t_score < 0.85 and auth_ok and exact_rt and a_narr and c_narr and a_narr & c_narr and na_w and na_w <= nf_w):  # 4 independent signals
                t_score = 0.85  # 'Shannara' vs 'The Sword of Shannara': title words contained, but runtime to the minute + narrator + author + series number agree
            if strict:  # replacing an existing ASIN: everything must match
                accept = t_score >= 0.85 and auth_ok and (dur_ok or dur_near_n)
            else:
                accept = t_score >= 0.8 and auth_ok and not dur_conflict or t_score >= 0.85 and dur_ok
            # realistic new-books test 2026-11-16: 'Night of the Hunter' / 'Passage to Dawn' / 'A Thousand Li 3' - title, author, narrator and
            # series number agree, the file is 14-30 min off Audible's runtime: a book WITHOUT an ASIN was rejected while the same evidence
            # was enough to REPLACE an ASIN. Accepted only when confirmed by narrator + one more signal (series / volume number,
            # distinctive title) - see near_only below; a candidate with the exact runtime still wins.
            # regress 2026-11-17: 'Homeland' (golden: no ASIN - the file's own listing is gone, the found recording is 30 min longer) -> at most
            # 20 min AND 3 % off ('Night of the Hunter' 17 min / 1.8 %, 'A Thousand Li 3' 14 min / 2.6 %; 'Passage to Dawn' 30 min stays unmatched)
            rt_off_ = abs((duration or 0) - (p.get('runtime_sec') or 0))
            near_only = bool(not strict and not accept and dur_near_n and t_score >= 0.85 and auth_ok and rt_off_ <= 1200 and rt_off_ <= 0.03 * (p.get('runtime_sec') or 0))
            if near_only: accept = True
            if accept:
                narr_hit = bool(a_narr and c_narr and a_narr & c_narr) or swapped_ or narr_as_author or narr_in_title or cast_hit_  # F430
                vol_hit = bool(f_nums and t_nums and f_nums & t_nums)
                ser_hit = any(an is not None and cn is not None and an == cn and (ak == ck or difflib.SequenceMatcher(None, ak, ck).ratio() >= 0.9)
                              for ak, an in _series_pairs(abs_series) for ck, cn in _series_pairs((p.get('meta_raw') or {}).get('series')))
                exact_long = len(normalize_title_text(title).split()) >= 4  # long, distinctive title (a short generic one such as 'Alice im Wunderland' is not enough)
                evidence = [n for n, v in (('title', t_score >= 0.85), ('author', auth_ok), ('runtime', dur_ok), ('narrator', narr_hit),
                                           ('volume-number', vol_hit), ('series-number', ser_hit), ('distinctive-title', exact_long)) if v]
                old_wrong = bool(SEARCH_CTX.get('old_title') and search_match_score(title, SEARCH_CTX['old_title'], '') < 0.5
                                 and not match_author(authors_list, SEARCH_CTX.get('old_authors') or ''))  # current ASIN is a different book
                if old_wrong: evidence.append('old-asin-is-another-book')
                if dup_resolved: evidence.append('duplicate-asin-resolved-by-exact-runtime')
                cand_pub = ((p.get('meta_raw') or {}).get('publisher') or {}).get('name')
                cand_year = str(parse_release_year((p.get('meta_raw') or {}).get('releaseDate')) or '')
                pub_year = bool(cand_pub and SEARCH_CTX.get('pub') and cand_year and SEARCH_CTX.get('year')
                                and plain_key(cand_pub) == plain_key(SEARCH_CTX['pub']) and cand_year == str(SEARCH_CTX['year']))
                if pub_year: evidence.append('publisher+year')
                extra = sum([narr_hit, vol_hit, ser_hit, exact_long, old_wrong, dup_resolved, pub_year])
                ser_loose = (not ser_hit) and any(an is not None and cn is not None and an == cn and an >= 2  # same number, series named differently
                                                  for _, an in _series_pairs(abs_series) for _, cn in _series_pairs((p.get('meta_raw') or {}).get('series')))
                if ser_loose and not dur_ok: evidence.append('series-number(other name)')
                confirmed = auth_ok and t_score >= 0.85 and ((dur_ok and extra >= 1) or (dur_near_n and not dur_ok and extra + ser_loose >= 2) or extra >= 2)
                # new-books test 2026-11-16 (user: only without false positives): a book WITHOUT an ASIN and WITHOUT any narrator in ABS has no
                # narrator evidence to give. Title (>= 0.95), author and the runtime to +-2 min of a recording of 2 h or more identify the
                # recording (the rule 'verified_recording' already used for a new book's title and cover). Not when an ASIN is replaced.
                solo_exact = bool(not strict and not SEARCH_CTX.get('has_asin') and not a_narr and auth_ok and t_score >= 0.95 and exact_rt
                                  and duration and duration >= 7200)
                if solo_exact and not confirmed:
                    confirmed = True; evidence.append('exact-runtime(no narrator in ABS)')
                # regress 2026-11-17: a long title is no second signal here ('The Self-Sufficient Homestead Recipe Book' for '... Garden',
                # another 'Strange Things in the Forest' recording) - narrator AND series / volume number AND title >= 0.95
                if near_only and not (confirmed and narr_hit and (vol_hit or ser_hit) and t_score >= 0.95):
                    logging.info(f"        ↪️ Rejected '{found_title}' [{cand}] (title {t_score:.2f}, author ✓, runtime off by "
                                 f"{abs(duration - p['runtime_sec']) / 60:.0f} min and not enough other evidence)")
                    continue
                ev_txt = ", ".join(evidence)
                LAST_MATCH.clear(); LAST_MATCH.update({'asin': cand, 'confirmed': confirmed, 'evidence': evidence, 'title': found_title, 'domain': domain,
                                   'runtime': p.get('runtime_sec'), 'narrators': p.get('narrators_raw') or [], 'authors': p.get('authors_raw') or [], 'pub_year': pub_year,
                                   'count': int(p.get('count') or 0), 'lang': (p.get('meta_raw') or {}).get('language')})
                msg = (f"        ✅ API match on {domain}: '{found_title}' [{cand}] (title {t_score:.2f}, author {'✓' if auth_ok else '✗'}, "
                       f"runtime {'✓' if dur_ok else '≈ (same narrator, inside tolerance)'}) evidence: {ev_txt}")
                if (strict or near_only) and not dur_ok and dur_near_n:  # keep looking: a candidate with exact runtime beats an approximate one
                    if near_pick is None: near_pick = (cand, dict(LAST_MATCH), msg)
                    continue
                # F260 (parallel review round 4): a hit WITHOUT the author check (title + runtime only) ended the search and blocked the right
                # book of the right author - it only ranks behind every confirmed hit
                if t_score < 0.99 or not auth_ok:
                    if best_pick is None or (bool(auth_ok), round(t_score, 2), dur_ok) > best_pick[0]: best_pick = ((bool(auth_ok), round(t_score, 2), dur_ok), cand, dict(LAST_MATCH), msg)
                    continue
                if not pub_year and SEARCH_CTX.get('pub') and SEARCH_CTX.get('year'):
                    if pending_pick is None: pending_pick = (cand, dict(LAST_MATCH), msg)
                    continue
                if not strict and not only_queries and not only_extra and narr_real_ and (nq or nq2) and dur_ok and not exact_rt:
                    # F437 (shadow test 2026-12-03, Temeraire 6-9 / Throne of Glass 1 took another listing): exact title, runtime 2-10 min off -
                    # the rest of this store's hits and the narrator queries are checked for the exact listing first (see below)
                    if inexact_pick is None: inexact_pick = (cand, dict(LAST_MATCH), msg)
                    continue
                logging.info(msg)
                return cand
            if duration and p.get('runtime_sec') and abs(duration - p['runtime_sec']) <= 120 and a_narr and c_narr and a_narr & c_narr and not LAST_SEARCH.get('weak'):
                LAST_SEARCH['weak'] = {'asin': cand, 'title': found_title, 'title_score': round(t_score, 2), 'author_ok': bool(auth_ok),
                                       'cand': {'title': found_title, 'authors': p.get('authors_raw') or [], 'narrators': p.get('narrators_raw') or [],
                                                'runtime_min': round(p['runtime_sec'] / 60), 'series': [f"{n} #{q}" if q else n for n, q in ((x.get('name') or x.get('title'), x.get('part') or x.get('sequence')) for x in ((p.get('meta_raw') or {}).get('series') or []))],
                                                'store': domain}}  # runtime to the minute + narrator agree, title/author do not: a human decides
            logging.info(f"        ↪️ Rejected '{found_title}' [{cand}] (title {t_score:.2f}, author {'✓' if auth_ok else '✗'}, runtime {'✓' if dur_ok else '✗' if dur_conflict else '?'})")
        if inexact_pick is not None:  # F437: no exact listing among this store's hits - the narrator queries, else the inexact one
            ex_ = exact_narrator_listing(title, authors_list, duration, lang, raw_title, required_lang, domain, narrators, abs_series,
                                         [q_ for q_ in (nq, nq2) if q_], inexact_pick[1].get('title'))
            if ex_: return ex_
            LAST_MATCH.clear(); LAST_MATCH.update(inexact_pick[1])
            logging.info(inexact_pick[2])
            return inexact_pick[0]
        if domain == domains[0] and (nq or nq2) and not best_pick and not near_pick and not only_queries and not only_extra:  # preferred store first: author+narrator filter there before another store wins
            rel_b = LAST_SEARCH['related']
            res = search_audible_api(title, authors_list, duration, lang, raw_title, required_lang, strict, domain, narrators, abs_series, only_queries=[q_ for q_ in (nq, nq2) if q_])
            if res: return res
            if rel_b and not LAST_SEARCH['related']: LAST_SEARCH['related'] = rel_b
        if best_pick: break  # do not search further stores when this store already has an acceptable hit
    if pending_pick:
        LAST_MATCH.clear(); LAST_MATCH.update(pending_pick[1])
        logging.info(pending_pick[2])
        return pending_pick[0]
    if best_pick:
        LAST_MATCH.clear(); LAST_MATCH.update(best_pick[2])
        logging.info(best_pick[3])
        return best_pick[1]
    if near_pick and not strict and narr_real_ and (nq or nq2) and not only_queries and not only_extra:
        # F437 (Throne of Glass 1: the same narrator's listing 10-20 min off was taken, the narrator queries never ran after it)
        ex_ = exact_narrator_listing(title, authors_list, duration, lang, raw_title, required_lang, near_pick[1].get('domain'), narrators, abs_series,
                                     [q_ for q_ in (nq, nq2) if q_], near_pick[1].get('title'))
        if ex_: return ex_
    if near_pick:
        LAST_MATCH.clear(); LAST_MATCH.update(near_pick[1])
        logging.info(near_pick[2])
        return near_pick[0]
    if (nq or nq2) and not only_queries and not only_extra:  # nothing found: author + narrator filter (generic titles like 'The Prince' hide the right recording)
        rel_before = LAST_SEARCH['related']
        res = search_audible_api(title, authors_list, duration, lang, raw_title, required_lang, strict, only_domain, narrators, abs_series, only_queries=[q_ for q_ in (nq, nq2) if q_])
        if res: return res
        if rel_before and not LAST_SEARCH['related']: LAST_SEARCH['related'] = rel_before
    if api_ok and not only_queries and not only_extra and queries and (nt_ := {normalize_title_text(t_) for t_ in (title, raw_title) if t_} - {''}):
        # nothing accepted: a long run of look-alike titles ('Terrifying Towns: ...' x 14) can push the EXACT title beyond the 5 hits
        # looked at. One deeper look at the first query (titles included); only exact-title products are checked (batch 79, 2026-11-09)
        dom0 = domains[0]; host0 = AUDIBLE_API_HOSTS[dom0]
        throttle('audible_api', host0)
        try:
            r2 = requests.get(f"https://{host0}/1.0/catalog/products", params={"num_results": 25, **queries[0], "response_groups": "product_desc"},
                              headers={"User-Agent": FIXED_USER_AGENT, "Accept": "application/json"}, timeout=15)
            exact_ = [x['asin'] for x in ((r2.json().get('products') or []) if r2.status_code == 200 else [])
                      if x.get('asin') and normalize_title_text(x.get('title') or '') in nt_]  # the search title (cleaned '06 X' = 'X', batch 97) or the raw one
        except (requests.RequestException, ValueError): exact_ = []
        if exact_:
            res = search_audible_api(title, authors_list, duration, lang, raw_title, required_lang, strict, dom0, narrators, abs_series,
                                     extra_candidates=exact_, only_extra=True)
            if res: return res
    return None if api_ok else False

def exact_narrator_listing(title, authors_list, duration, lang, raw_title, required_lang, domain, narrators, abs_series, queries, pick_title):
    """F437 (shadow test 2026-12-03, Temeraire 6-9 / Throne of Glass 1): an exact-title listing 2-20 min off the file is taken only when the
    narrator queries (author + narrator, title + narrator) of that store hold no listing of the SAME title with the runtime to 2 min.
    Returns that ASIN (LAST_MATCH = its evidence) or None (LAST_MATCH, LAST_SEARCH 'related' as before)."""
    if not queries or not domain or not duration: return None
    keep_ = {k_: SEARCH_CTX.get(k_) for k_ in ('need_exact_rt', 'exact_why')}
    lm_, rel_ = dict(LAST_MATCH), LAST_SEARCH.get('related')
    SEARCH_CTX['need_exact_rt'], SEARCH_CTX['exact_why'] = True, 'looking for the exact listing of an inexact hit'
    try:
        res = search_audible_api(title, authors_list, duration, lang, raw_title, required_lang, False, domain, narrators, abs_series, only_queries=queries)
    finally:
        for k_, v_ in keep_.items(): SEARCH_CTX[k_] = v_
    if rel_ and not LAST_SEARCH.get('related'): LAST_SEARCH['related'] = rel_
    if res and LAST_MATCH.get('asin') == res and LAST_MATCH.get('confirmed') and pick_title \
            and normalize_title_text(LAST_MATCH.get('title') or '') == normalize_title_text(pick_title):
        logging.info(f"        🎯 Exact listing of the same title found by the narrator query: [{res}]")
        return res
    LAST_MATCH.clear(); LAST_MATCH.update(lm_)
    return None

def find_missing_asin(title, authors_list, duration, lang, raw_title=None, required_lang=None, strict=False,
                      only_domain=None, narrators=None, abs_series=None):
    logging.info(f"      -> 🔎 Searching Replacement ASIN for '{title}'{f' on {only_domain}' if only_domain else ''}"
                 f"{' (strict: title, author, runtime and narrator must match)' if strict else ''}...")
    if narrators and authors_list and all(any(same_person_name(n, a) for a in authors_list) for n in narrators if n):
        narrators = None  # the 'narrator' is only the author (file tags of a self-read book or a tagging error): no evidence (Overlord 13)
    if USE_AUDIBLE_API:
        res = search_audible_api(title, authors_list, duration, lang, raw_title, required_lang, strict, only_domain, narrators, abs_series)
        if only_domain: return res or None  # preferred-store search: no web fallback, keep the existing ASIN
        if res is not False: return res
        logging.info("        ↪️ API search unavailable, falling back to web search...")
    res = find_missing_asin_web(title, authors_list, duration, lang)
    if res:
        # F391 (round 29): the web scraper checks no volume, narrator or language ('The Hunter's Code' 1 and 2: same title / narrator,
        # 2 min apart) - its hit is never written, it goes to the review list like every unconfirmed match
        LAST_MATCH.clear(); LAST_MATCH.update({'asin': res, 'confirmed': False, 'evidence': ['web search'], 'title': title, 'domain': 'web'})
    return res

def find_missing_asin_via_series(title, authors_list, duration, lang, raw_title=None, required_lang=None, strict=False, narrators=None, abs_series=None):
    """Same verification as the search, but the candidates come from the Audible series listing (books the search does not return)."""
    domain = search_domains(required_lang or lang)[0]
    extras = series_candidates(abs_series, authors_list, duration, domain)
    if not extras: return None
    logging.info(f"      -> 📚 Audible series listing: {len(extras)} book(s) of the same series with matching runtime and author")
    res = search_audible_api(title, authors_list, duration, lang, raw_title, required_lang, strict, domain, narrators, abs_series,
                             extra_candidates=extras, only_extra=True)
    return res or None

def find_missing_asin_web(title, authors_list, duration, lang):
    doms = ["www.audible.com", "www.audible.de"]
    if lang and str(lang).strip().lower() in GERMAN_LANG_CODES: doms = ["www.audible.de", "www.audible.com"]
    prim_auth = authors_list[0] if authors_list else ""
    strategies = [
        {"params": {"title": title, "author_author": prim_auth, "ipRedirectOverride": "true"}, "mode": "Strict"},
        {"params": {"title": title, "ipRedirectOverride": "true"}, "mode": "TitleOnly"}
    ]

    for d in doms:
        for strat in strategies:
            r, soup = fetch_url(f"https://www.audible.de/search" if "audible.de" in d else f"https://{d}/search", params=strat["params"], domain=d)
            if not soup: continue
            for item in soup.find_all('li', class_=re.compile(r'productListItem')):
                asin = item.get('data-asin') or (item.find('div', attrs={'data-asin': True}) or {}).get('data-asin')
                if not asin: continue
                ft = item.find('h3', class_=re.compile(r'bc-heading'))
                if not ft: continue
                found_title = ft.get_text(strip=True)
                t_score = difflib.SequenceMatcher(None, title.lower(), found_title.lower()).ratio()
                if t_score < 0.7: continue

                dur_match = False
                found_dur_sec = 0
                if rt := item.find('li', class_=re.compile(r'runtimeLabel')):
                    h = re.search(r'(\d+)\s*(?:Std|hr|h)', rt.text)
                    m = re.search(r'(\d+)\s*(?:Min|m)', rt.text)
                    found_dur_sec = (int(h.group(1))*3600 if h else 0) + (int(m.group(1))*60 if m else 0)
                    if found_dur_sec > 0:
                        if duration and abs(duration - found_dur_sec) < 300: dur_match = True
                    else: dur_match = True 

                found_auth = ""
                if auth_tag := item.find('li', class_=re.compile(r'authorLabel')):
                    found_auth = auth_tag.get_text(strip=True).replace('By:', '').strip()
                auth_match = match_author(authors_list, found_auth)

                if t_score > 0.7 and auth_match:
                    if duration and found_dur_sec > 0 and not dur_match:
                          logging.info(f"        ⚠️ Skipped candidate '{found_title}': Author matches, but duration differs > 15m (ABS: {int(duration)}s vs Web: {found_dur_sec}s).")
                          continue
                    return asin
                if t_score > 0.8 and dur_match and duration:
                    logging.info(f"        ✅ Accepted '{found_title}' based on Title+Duration match (Author mismatch ignored: '{prim_auth}' vs '{found_auth}')")
                    return asin
    return None

def scrape_gr_details(url, require_book_page=False):
    r, soup = fetch_url(url, source='goodreads')
    if not soup: return None
    # An ID search without an exact hit returns a result list. Scraping that would pick up
    # the rating of an arbitrary first result, so only accept real book pages here.
    if require_book_page and "/book/show/" not in r.url: return None
    res = {'url': r.url, 'source': 'GR'}
    res['page_title'] = page_title(soup)
    if mini := soup.find('span', class_='minirating'):
        txt = mini.get_text()
        if m := re.search(r'(\d+[.,]\d+)\s+avg rating', txt):
            if is_valid_rating(m.group(1).replace(',', '.')): res['val'] = m.group(1).replace(',', '.')
        if m := re.search(r'([\d,.]+)\s+ratings', txt): res['count'] = int(re.sub(r'[^\d]', '', m.group(1)))
    if not res.get('count') or not res.get('val'):
        for s in soup.find_all('script', type='application/ld+json'):
            try:
                d = json.loads(s.string)
                if 'aggregateRating' in d:
                    val = d['aggregateRating'].get('ratingValue')
                    if is_valid_rating(val): res['val'] = val
                    c_votes = d['aggregateRating'].get('ratingCount')
                    c_reviews = d['aggregateRating'].get('reviewCount')
                    if c_votes: res['count'] = int(c_votes)
                    elif c_reviews: res['count'] = int(c_reviews) 
                if d.get('isbn'): res['isbn'] = d['isbn']
                if d.get('name'): res['name'] = d['name']
                if d.get('author'): res['author'] = ", ".join(a.get('name', '') for a in (d['author'] if isinstance(d['author'], list) else [d['author']]) if isinstance(a, dict))
            except Exception: pass
    if 'val' not in res:
        if m := re.search(r'(\d+[.,]\d+)\s+avg rating', soup.get_text()): res['val'] = m.group(1).replace(',', '.')
    if 'count' not in res:
        if m := re.search(r'([\d,.]+)\s+ratings', soup.get_text()): res['count'] = int(re.sub(r'[^\d]', '', m.group(1)))
    if 'isbn' not in res and (meta_isbn := (soup.find('meta', property="books:isbn") or {}).get('content')): res['isbn'] = meta_isbn
    if 'isbn' not in res and (m := RE_ISBN_JSON.search(r.text)): res['isbn'] = m.group(1)
    if 'asin' not in res:
        if m := RE_ASIN_JSON.search(r.text) or RE_URL_ASIN.search(r.text): res['asin'] = m.group(1)
        if not res.get('asin'):
            if m := re.search(r'ASIN[:\s]*(B0\w+)', soup.get_text()): res['asin'] = m.group(1)
    if 'val' not in res:
        logging.info(f"        🔍 GR page loaded but no rating found (layout change?): {r.url} (title: '{page_title(soup)}')")
        return None
    return res

def get_goodreads_data(isbn, title, authors, prim_auth, cached_url=None, hc_ids=None, force=False):
    """Returns (data, status) with status in 'found', 'not_found', 'blocked', 'deferred', 'disabled'.
    cached_url: Goodreads book page found in an earlier run (1 request instead of a search)."""
    if not GOODREADS_ENABLED:
        logging.info("      -> ⏭️ Goodreads disabled (GOODREADS_ENABLED=false)")
        return None, 'disabled'
    if GR_STATE['blocked']:
        logging.info("      -> ⏭️ Goodreads skipped (blocked earlier in this run)")
        return None, 'blocked'
    GR_STATE['seen'] = GR_STATE.get('seen', 0) + 1
    if GOODREADS_SAMPLE > 1 and not force and GR_STATE['seen'] % GOODREADS_SAMPLE != 0:
        logging.info(f"      -> ⏭️ Goodreads: not this book's turn (every {GOODREADS_SAMPLE}. book); it is re-checked later")
        stats['gr_deferred'] += 1
        return None, 'deferred'
    if GR_STATE.get('cool_until', 0) > time.monotonic():
        # log check 2026-11-18: during one worker's cool-down the other workers kept asking (3 challenged requests in 23 s)
        logging.info("      -> ⏭️ Goodreads skipped (cool-down after a block, another book waits for it); re-checked later")
        stats['gr_deferred'] += 1
        return None, 'deferred'
    logging.info("      -> Checking www.goodreads.com")
    while True:
        try:
            return _goodreads_lookup(isbn, title, authors, prim_auth, cached_url, hc_ids)
        except SourceBlockedException as e:
            if GR_STATE.get('cool_until', 0) > time.monotonic():  # this request was already on its way when the block came
                stats['gr_deferred'] += 1
                return None, 'deferred'
            # selection runs ('only new', quick mode, single fixes) never wait: Goodreads is skipped and asked again in a later run
            # (a quick run waited 15 min for one book, 2026-11-15); the source state keeps it due
            max_cd = 0 if ONLY_ITEMS else GR_MAX_COOLDOWNS
            if GR_STATE['cooldowns'] < max_cd:
                GR_STATE['cooldowns'] += 1
                pause = max(GR_BLOCK_COOLDOWN, GR_STATE.pop('retry_after', 0) or 0)  # the server's Retry-After wins when longer
                GR_STATE['cool_until'] = time.monotonic() + pause  # ONE cool-down for all workers: nobody asks Goodreads meanwhile
                logging.warning(f"        ⏸️ Goodreads blocks requests: {e}. Cool-down {pause}s, then retrying ({GR_STATE['cooldowns']}/{max_cd})...")
                log_pause(title, f"Goodreads blocks requests ({e}); retry {GR_STATE['cooldowns']}/{max_cd}", pause)
                time.sleep(pause)
                GR_STATE['cool_until'] = 0
                logging.warning(f"▶️ Goodreads pause over, retrying (book: '{title}')", extra={'now': True})
                continue
            GR_STATE['blocked'] = True
            logging.warning(f"        🛑 Goodreads still blocks requests: {e}. Skipping Goodreads for the rest of this run.")
            return None, 'blocked'

def gr_volume_conflict(a, b):
    """F303 (parallel review round 6): both name a volume WORD (Vol./Book/Part/#) and share none. A bare trailing number is part of the
    title ('Metro 2033' vs Goodreads 'Metro 2033 (Metro, #1)', 'Catch-22', 'Agent 6') - extract_volume took it as volume 2033."""
    # F320 (parallel review round 7): the bare trailing number counts again ('Defiance of the Fall 2' vs '3') - but a number that stands
    # anywhere in the other title is shared ('Metro 2033' vs 'Metro 2033 (Metro, #1)')
    # F337: only the main title (before ' (') and no comma-grouped number ('Warhammer 40,000: Book 1' hid '#40' vs Book 1)
    tok = lambda s: {strip_lead0(x) for x in re.findall(r'(?<![\d.,])\d+(?:\.\d+)?(?![\d.]|,\d)', str(s or '').split(' (')[0])}
    ka, kb = extract_volume(a), extract_volume(b)
    # F367 (parallel review round 19): a title without a number ('Heretical Fishing') is volume <series number> - Goodreads' '... 6' page was
    # taken for book 1 (8966 -> 7 ratings; Path of the Berserker, He Who Fights with Monsters, Falling with Folded Wings)
    if not ka:
        ka = {f"{float(n_):g}" for _, n_ in (GR_CTX.get('series') or []) if n_ and re.fullmatch(r'\d+(?:\.\d+)?', str(n_).strip())}  # F368: '1.0' = '#1'
        kb = extract_volume(str(b or '').split(' (')[0])  # F368: only the MAIN title - '(Legacy of the Drow, #4)' is Goodreads' own numbering
        # F369: ... unless that parenthesis names one of the book's OWN series ('The Remaining (The Remaining, #1)' for The Remaining: Trust #7)
        if (m_ := re.search(r'\(([^()]*?),?\s*(?:#|Book\s+)(\d+(?:\.\d+)?)\)\s*$', str(b or ''))) and any(
                title_similarity(re.sub(r'(?i)\b(series|saga|novels?)\b', '', m_.group(1)).strip(), re.sub(r'(?i)\b(series|saga|novels?)\b', '', str(n_ or '')).strip()) >= 0.9
                for n_, _ in (GR_CTX.get('series') or [])) and '.' not in m_.group(2) and int(m_.group(2)) >= 1 and all('.' not in x_ and float(x_) >= 1 for x_ in ka):
            kb = kb | {f"{float(m_.group(2)):g}"}  # F372: whole numbers only (prequels 0.1 / 0.5 are numbered differently by each source)
    return bool(ka and kb and not ka & kb and not ka & tok(b) and not kb & tok(a))

def gr_page_matches(d, title, authors):
    """The Goodreads page must be THIS book: title similar and (author matches or page lists no author)."""
    t = max(title_similarity(clean_title(title), clean_title(d.get('name') or d.get('page_title') or '')),
            search_match_score(title, d.get('name') or d.get('page_title') or '', ''))
    a_ok = match_author(authors, d['author']) if d.get('author') else None
    # F274 (parallel review round 5): another VOLUME of the same series passed (Reincarnated ... Vol. 2-5 all on Volume 1's page, Shield Hero 1
    # on 11, Spice and Wolf 2 on 24) - both name a volume and they share none: another book
    if gr_volume_conflict(title, d.get('name') or d.get('page_title')): return False, t, a_ok  # F303
    return t >= 0.8 and a_ok is not False, t, a_ok

def _gr_budget_left():
    """Search budget of this run (book pages have their own, GOODREADS_PAGES_PER_RUN)."""
    if GOODREADS_MAX_PER_RUN and GR_STATE['searches'] >= GOODREADS_MAX_PER_RUN:
        if GR_STATE['searches'] == GOODREADS_MAX_PER_RUN:
            logging.info(f"        ⏭️ Goodreads search budget for this run reached ({GOODREADS_MAX_PER_RUN}). Remaining books follow in the next runs.")
            GR_STATE['searches'] += 1  # log only once
        return False
    return True

def _gr_book_pages(isbn, title, authors, hc_ids, cached_url):
    """Primary path (allowed by Goodreads' robots.txt): the book page itself, from a known URL, a Hardcover Goodreads ID
    or the ISBN page. Every page counts against GOODREADS_PAGES_PER_RUN; Goodreads guards these pages more strictly
    than the search (measured 2026-11-04: challenge after 3-7 pages), so the budget stays small.
    Raises SourceBlockedException on a bot challenge (the caller then falls back to the search list)."""
    cands = []; GR_CTX['cache_rejected'] = False
    if cached_url: cands.append((cached_url, 'Cache'))
    cands += [(f"https://www.goodreads.com/book/show/{g}", 'Hardcover-ID') for g in (hc_ids or [])[:GR_ID_TRIES]]
    if q := normalize_isbn(isbn): cands.append((f"https://www.goodreads.com/book/isbn/{q}", 'ISBN Lookup'))
    seen = set()
    for url, src in cands:
        gid = (m.group(1) if (m := RE_GR_BOOK_ID.search(url)) else url)
        if gid in seen: continue
        seen.add(gid)
        if GR_STATE['pages'] >= GOODREADS_PAGES_PER_RUN:
            if GR_STATE['pages'] == GOODREADS_PAGES_PER_RUN:
                logging.info(f"        ⏭️ Goodreads book-page budget for this run reached ({GOODREADS_PAGES_PER_RUN}); search list only from here")
                GR_STATE['pages'] += 1
            return None
        GR_STATE['pages'] += 1
        d = scrape_gr_details(url, require_book_page=True)
        if not d: continue
        ok, t, a_ok = gr_page_matches(d, title, authors)
        if src == 'Cache' and not ok: GR_CTX['cache_rejected'] = True  # F304: the only proof for dropping the cached link
        logging.info(f"        🔗 Goodreads page via {src}: '{d.get('name') or d.get('page_title')}' title {t:.2f}, author {'?' if a_ok is None else '✓' if a_ok else '✗'}")
        if ok and d.get('count'):
            d['source'] = src
            logging.info(f"        ✅ Goodreads via {src} (Count: {d.get('count')}, Rating: {round(safe_float(d.get('val')), 2)})")
            return d
    return None

def _goodreads_lookup(isbn, title, authors, prim_auth, cached_url, hc_ids=None, manual_url=None):
    GR_CTX['cache_rejected'] = False  # F322: per book (the page path may be skipped - the previous book's flag stayed)
    known = {str(g) for g in (hc_ids or [])}
    if (manual_url := manual_url or GR_CTX.get('manual')) and (m_ := RE_GR_BOOK_ID.search(str(manual_url))): known.add(m_.group(1))  # F356: YOUR link confirms its row (not the cache)
    # F354 (parallel review round 12): the CACHED id is no confirmation for the list path - a cached page of another volume came back in
    # through 'Text Search (known id)' (which skips the volume check); only Hardcover's ids confirm a row
    # 1) book page (robots.txt allows /book/show and /book/isbn) - small budget per run
    if GR_BOOK_PAGES and not GR_STATE.get('pages_blocked') and GOODREADS_PAGES_PER_RUN > 0:
        try:
            if d := _gr_book_pages(isbn, title, authors, hc_ids, cached_url):
                return d, 'found'
        except SourceBlockedException as e:
            GR_STATE['pages_blocked'] = True
            logging.warning(f"        ⚠️ Goodreads blocks book pages: {e}. Book pages off for this run, search list as fallback.")
    # 2) fallback: the search list (rating from the result row; known ids only confirm a row). A block here stops Goodreads.
    if not _gr_budget_left():
        stats['gr_deferred'] += 1
        return None, 'deferred'
    GR_STATE['searches'] += 1
    d = _search_goodreads(isbn, title, authors, prim_auth, known_ids=known, list_only=True)
    if d and cached_url and GR_CTX.get('cache_rejected') and RE_GR_BOOK_ID.search(cached_url) and RE_GR_BOOK_ID.search(str(d.get('url') or '')) \
            and RE_GR_BOOK_ID.search(cached_url).group(1) == RE_GR_BOOK_ID.search(str(d['url'])).group(1):
        return None, 'not_found'  # F354: the list row of the page just rejected as another book
    return d, ('found' if d else 'not_found')

RE_GR_LIST_RATING = re.compile(r'(\d[.,]\d{1,2})\s*avg rating\s*[—–-]?\s*([\d,.]+)\s*ratings?', re.IGNORECASE)
RE_GR_BOOK_ID = re.compile(r'/book/show/(\d+)')

def list_rating(link):
    """Read 'x.xx avg rating — n ratings' from the result container of a search hit.
    Only containers that belong to exactly one book are used, so we never take a neighbour's rating."""
    node = link
    for _ in range(8):
        node = node.parent
        if node is None: return None
        ids = {m.group(1) for a in node.find_all('a', href=RE_GR_BOOK_ID) if (m := RE_GR_BOOK_ID.search(a['href']))}
        if len(ids) > 1: return None
        if m := RE_GR_LIST_RATING.search(node.get_text(" ", strip=True)):
            val, cnt = m.group(1).replace(',', '.'), int(re.sub(r'[^\d]', '', m.group(2)) or 0)
            return (val, cnt) if is_valid_rating(val) and cnt > 0 else None
    return None

def parse_gr_search_results(soup):
    """Return [(title, absolute_url, author, (rating, count) or None)] from a Goodreads search page.
    Tries the classic table layout first, then a layout-independent fallback that pairs every
    /book/show/ link with the nearest /author/show/ link."""
    results, seen = [], set()
    def add(link, author):
        href = urllib.parse.urljoin("https://www.goodreads.com", link.get('href', '')).split('?')[0]
        t = link.get_text(" ", strip=True)
        if not t or href in seen: return
        seen.add(href); results.append((t, href, author, list_rating(link)))

    rows = soup.find_all('tr', itemtype=re.compile(r'schema\.org/Book'))
    for row in rows:
        link = row.find('a', class_='bookTitle') or row.find('a', href=re.compile(r'/book/show/'))
        auth = row.find('a', class_='authorName') or row.find('a', href=re.compile(r'/author/show/'))
        if link: add(link, auth.get_text(" ", strip=True) if auth else "")
    if results: return results

    for link in soup.find_all('a', href=re.compile(r'/book/show/\d+')):
        node, auth = link, None
        for _ in range(6):  # walk up to the result container
            node = node.parent
            if node is None: break
            if auth := node.find('a', href=re.compile(r'/author/show/')): break
        add(link, auth.get_text(" ", strip=True) if auth else "")
    return results

RE_GR_NEXT_BOOK = re.compile(r'"__typename":"Book",')

def _unjs(s):
    try: return json.loads(f'"{s}"')
    except ValueError: return s

def parse_gr_next_results(html):
    """New Goodreads search layout (Next.js, seen 2026-11-04): the result books are embedded as JSON inside JS strings.
    Returns [(title, url, author, (rating, count) or None)] like parse_gr_search_results. work.stats = all editions,
    the same number the classic list shows."""
    if '"__typename' not in html and '\\"__typename' not in html: return []
    text = html.replace('\\"', '"')
    out, seen = [], set()
    for chunk in RE_GR_NEXT_BOOK.split(text)[1:]:
        chunk = chunk[:6000]  # one book object
        m_url = re.search(r'"webUrl":"(https://www\.goodreads\.com/book/show/\d+[^"]*)"', chunk)
        m_title = re.search(r'"legacyId":\d+,"title":"((?:[^"\\]|\\.)*)"', chunk)
        if not (m_url and m_title): continue
        url = m_url.group(1).split('?')[0]
        if url in seen: continue
        seen.add(url)
        m_auth = re.search(r'"primaryContributorEdge":\{.*?"name":"((?:[^"\\]|\\.)*)"', chunk)
        m_st = re.search(r'"averageRating":([\d.]+),"ratingsCount":(\d+)', chunk)
        rating = (m_st.group(1), int(m_st.group(2))) if m_st and int(m_st.group(2)) > 0 and is_valid_rating(m_st.group(1)) else None
        ser = [(_unjs(m.group(2)), m.group(1), m.group(3)) for m in re.finditer(
            r'"seriesPlacement":"([^"]*)","series":\{"__typename":"Series","id":"[^"]*","title":"((?:[^"\\]|\\.)*)","webUrl":"(https://www\.goodreads\.com/series/[^"]+)"', chunk.split('"primaryContributorEdge"')[0])]
        GR_ROW_SERIES[url] = ser
        out.append((_unjs(m_title.group(1)), url, _unjs(m_auth.group(1)) if m_auth else '', rating))
    return out

GR_ROW_SERIES = _TLDict('gr_row_series')  # result url -> [(series name, placement, series page url)] of the last parsed page (per thread)
GR_CTX = _TLDict('gr_ctx')                # {'series': [(name, number)]} of the book being looked up (set by the caller, per thread)
HC_CTX = _TLDict('hc_ctx')                # {'lang': ABS language of the book being looked up} (per thread)

def _num_eq(a, b):
    try: return float(str(a).strip()) == float(str(b).strip())
    except (TypeError, ValueError): return False

def gr_series_match(name, placement, ours):
    """Same series (name nearly equal after cleaning) AND exactly the same volume number."""
    clean = lambda x: re.sub(r'\s*\([^)]*\)\s*$', '', x or '').strip()
    return any(n and title_similarity(clean(n), clean(name)) >= 0.9 and _num_eq(num, placement) for n, num in ours)

def gr_series_page(url, number, authors):
    """Goodreads series page (one request): the volume with exactly this number, if its author matches. Returns (title, url, (val, count)) or None."""
    r, soup = fetch_url(url, source='goodreads')
    if not soup: return None
    hits = []
    for m in re.finditer(r'data-react-class="ReactComponents.SeriesList" data-react-props="([^"]*)"', r.text):
        try: d = json.loads(html_lib.unescape(m.group(1)))
        except ValueError: continue
        heads = d.get('seriesHeaders') or []
        for i, e in enumerate(d.get('series') or []):
            b = e.get('book') or {}
            head = heads[i] if i < len(heads) and isinstance(heads[i], str) else ''
            num = (re.search(r'(\d+(?:\.\d+)?)', head) or re.search(r'#(\d+(?:\.\d+)?)\)', b.get('title') or '') or [None, None])[1]
            if not _num_eq(num, number): continue
            if not match_author(authors, (b.get('author') or {}).get('name') or ''): continue
            if b.get('ratingsCount') and is_valid_rating(b.get('avgRating')):
                hits.append((b.get('title'), urllib.parse.urljoin('https://www.goodreads.com', b.get('bookUrl') or ''), (str(b['avgRating']), int(b['ratingsCount']))))
    hits = list({h[1]: h for h in hits}.values())
    return hits[0] if len(hits) == 1 else None  # two books with the same number (e.g. 1 and 1.0 editions): ambiguous -> nothing

_gr_sample_saved = {'done': False}
def save_gr_sample(html, q):
    """Store the first unparseable search page per run so the layout can be inspected."""
    if _gr_sample_saved['done']: return
    _gr_sample_saved['done'] = True
    try:
        path = os.path.join(LOG_DIR, "goodreads_search_sample.html")
        with open(path, 'w', encoding='utf-8') as f: f.write(html)
        logging.info(f"        💾 Saved unparseable GR search page for '{q}' to {path}")
    except OSError: pass

def _search_goodreads(isbn, title, authors, prim_auth, known_ids=None, list_only=False):
    """list_only: never load a book page (an ISBN lookup and a direct search hit both redirect to one) - only the result list."""
    known_ids = known_ids or set()
    LOOKUP_HITS['goodreads'] = 0
    # Audible ASINs practically never resolve on Goodreads, so only the ISBN is tried
    for q_id, src in [(normalize_isbn(isbn), 'ISBN Lookup')]:
        if q_id and not list_only:
            # /book/isbn/<isbn> redirects straight to the book page (1 request instead of search + page)
            if d := scrape_gr_details(f"https://www.goodreads.com/book/isbn/{q_id}", require_book_page=True):
                d['source'] = src
                logging.info(f"        ✅ Found via {src} (Count: {d.get('count')}, Rating: {round(safe_float(d.get('val')), 2)})")
                return d
    base_title = clean_title(title)
    searches = []
    # title first: 'title + author' mostly returns third-party summaries ('Summary of X by Y') for popular books
    for q in ([title, base_title, f"{base_title} {prim_auth}"] if list_only else [f"{title} {prim_auth}", f"{base_title} {prim_auth}", title, base_title]):
        q = q.strip()
        if q and q not in searches: searches.append(q)  # No duplicate requests
    norm_target = normalize_title_text(title)
    series_pages = {}  # our series seen in the results, but with other volume numbers -> series page as the last step

    for q in searches:
        r, soup = fetch_url(f"https://www.goodreads.com/search", params={"q": q}, source='goodreads')
        if not soup: LOOKUP_HITS['goodreads'] = None; continue  # no answer: unknown, never 'absent'
        if "/book/show/" in r.url:
            if LOOKUP_HITS['goodreads'] is not None: LOOKUP_HITS['goodreads'] += 1
            if list_only:  # redirected to a book page: read it (it is loaded anyway), but this is what Goodreads blocks
                logging.info(f"        ↪️ GR search '{q}' redirected to a book page")
            if (d := scrape_gr_details(r.url)) and gr_page_matches(d, title, authors)[0] and d.get('count'):  # F275: a redirect is checked like any page
                d['source'] = 'Text Search (Direct Hit)'
                logging.info(f"        ✅ Found via Text Search (Direct) (Count: {d.get('count')}, Rating: {round(safe_float(d.get('val')), 2)})")
                return d
        else:
            best_url, best_score, best_rating = None, 0.0, None
            results = parse_gr_next_results(r.text) or parse_gr_search_results(soup)  # new (Next.js) and classic layout
            if LOOKUP_HITS['goodreads'] is not None: LOOKUP_HITS['goodreads'] += len(results)
            if not results and 'No results' not in r.text and 'noResults' not in r.text: LOOKUP_HITS['goodreads'] = None  # unparseable, not empty
            if not results:
                logging.info(f"        🔍 GR search '{q}': no results parsed (title: '{page_title(soup)}', {len(r.text)} bytes)")
                if len(r.text) > 50000: save_gr_sample(r.text, q)
            ours = GR_CTX.get('series') or []
            for found_title, found_url, found_auth, found_rating in results:
                if ours and match_author(authors, found_auth):
                    for sname, splace, surl in GR_ROW_SERIES.get(found_url) or []:
                        if gr_series_match(sname, splace, ours):
                            if found_rating:
                                d = {'url': found_url, 'val': found_rating[0], 'count': found_rating[1], 'source': 'Text Search (series + number)'}
                                logging.info(f"        ✅ Found via Text Search (same series '{sname}' #{splace}, author ✓, no page load) (Count: {d['count']}, Rating: {round(safe_float(d['val']), 2)})")
                                return d
                        elif any(title_similarity(n, sname) >= 0.9 for n, _ in ours): series_pages.setdefault(surl, sname)
                norm_found = normalize_title_text(found_title)
                t_score = difflib.SequenceMatcher(None, norm_target, norm_found).ratio()
                if (len(norm_target) > 3 and norm_target in norm_found) or (len(norm_found) > 3 and norm_found in norm_target): t_score += 0.15
                if not match_author(authors, found_auth): continue
                gid = (RE_GR_BOOK_ID.search(found_url) or [None, None])[1]
                if gid not in known_ids and gr_volume_conflict(title, found_title): continue  # F274/F303: another volume (an id Hardcover named stays)
                if gid in known_ids and t_score > 0.6 and found_rating:  # the id Hardcover / an earlier run named, author matches
                    d = {'url': found_url, 'val': found_rating[0], 'count': found_rating[1], 'source': 'Text Search (known id)'}
                    logging.info(f"        ✅ Found via Text Search (known Goodreads id {gid}, no page load) (Count: {d['count']}, Rating: {round(safe_float(d['val']), 2)})")
                    return d
                if t_score > 0.75 and t_score > best_score:
                    best_score, best_url, best_rating = t_score, found_url, found_rating
            if best_url and best_rating:
                # Rating is already in the result list: no need to load the book page
                d = {'url': best_url, 'val': best_rating[0], 'count': best_rating[1], 'source': 'Text Search (List)'}
                logging.info(f"        ✅ Found via Text Search (List, no page load) (Count: {d['count']}, Rating: {round(safe_float(d['val']), 2)})")
                return d
            if best_url and not list_only:
                if d := scrape_gr_details(best_url): 
                    d['source'] = 'Text Search (List Match)'
                    logging.info(f"        ✅ Found via Text Search (List) (Count: {d.get('count')}, Rating: {round(safe_float(d.get('val')), 2)})")
                    return d
    for surl, sname in list(series_pages.items())[:1]:  # one series page at most
        num = next((n for nm, n in (GR_CTX.get('series') or []) if title_similarity(nm, sname) >= 0.9 and n), None)
        if num is None: break
        if h := gr_series_page(surl, num, authors):
            d = {'url': h[1], 'val': h[2][0], 'count': h[2][1], 'source': 'Series page'}
            logging.info(f"        ✅ Found via series page '{sname}' #{num}: '{h[0]}' (Count: {d['count']}, Rating: {round(safe_float(d['val']), 2)})")
            return d
        logging.info(f"        🔍 GR series page '{sname}': no single volume #{num} by this author")
    logging.info("        ❌ Not found via ID or Text.")
    return None

# ================= HARDCOVER =================
# GraphQL API (https://api.hardcover.app/v1/graphql). Only ratings are taken, never metadata.
# Lookup order: manual link -> cached book id -> ASIN/ISBN edition -> title+author search (strict match).
HC_URL = 'https://api.hardcover.app/v1/graphql'
HC_STATE = {'disabled': None, 'requests': 0, 'daily_left': None, 'cooldowns': 0}
HC_USAGE = {'day': '', 'requests': 0}

def hc_usage_today():
    """Live Hardcover requests already made today (UTC day) by this tool - the own budget, independent of the account plan."""
    day = datetime.now(timezone.utc).strftime('%Y-%m-%d')
    if HC_USAGE.get('day') != day: HC_USAGE.update(day=day, requests=0)
    return HC_USAGE['requests']
HC_CACHE, HC_PREFETCH = {}, {}  # key -> {'id', 'slug'} (persisted) | book id -> book (bulk refresh of cached books)
HC_DAILY_RESERVE = 25  # stop before the daily limit is used up completely
HC_BOOK_FIELDS = "id title subtitle slug rating ratings_count compilation cached_featured_series contributions { author { name } } book_mappings(where:{platform_id:{_eq:1}}, limit:8){ external_id }"
HC_EDITIONS_Q = "editions(where:{release_date:{_is_null:false}}, order_by:{release_date:asc}, limit:60){ release_date }"  # F446
if not (recorder.RECORD_DIR or recorder.REPLAY_DIR):  # live: also the role of every contributor (illustrator, translator, ...); recordings keep the old query
    HC_BOOK_FIELDS = HC_BOOK_FIELDS.replace("contributions { author { name } }", "contributions { contribution author { name } }")
    # F446 (shadow test 2026-12-03, Small Gods 1992 -> 2022, Good Omens 1990 -> 2009): editions(limit:60) in Hardcover's own order were a
    # random sample of a big book - the first release was often not among them. The EARLIEST 60 dated editions now (HC_EDITIONS_Q)
    HC_BOOK_FIELDS += " release_year " + HC_EDITIONS_Q  # user 2026-11-15: the BOOK's release (+ editions to check it)
    HC_BOOK_FIELDS += " description cached_tags"  # user 2026-11-16: fallback description / genres when Audible has none
# Hits that are not the book itself (unless the ABS title says so too)
RE_HC_SPECIAL = re.compile(r'(?i)\b(graphic novel|comic|manga|coloring|colouring|adventure module|sourcebook|summary of|study guide|'
                           r'sparknotes|cliffsnotes|box(?:ed)? set|boxset|omnibus|collection|collector\W?s edition|books? \d+\s*[-–&]\s*\d+|summary|workbook)\b')
# F364/F366: edition labels apart - an ABS title 'Elantris: Tenth Anniversary Special Edition' must not switch off the FORMAT checks above
RE_HC_EDITION = re.compile(r'(?i)\b(special edition|anniversary edition|deluxe edition)\b')
# F465 (shadow test 2026-12-03 P6, 'Consider Phlebas: Booktrack Edition'): an audio edition label at the end of the title is no part of
# the book's title on Hardcover
RE_HC_SEARCH_EDITION = re.compile(r'(?i)\s*(?:\(\s*|[:\-–]\s*)(?:booktrack|unabridged|audio(?:book)?)\s+edition\s*\)?\s*$')
# Hardcover main titles that name a whole series ('The High Druid of Shannara Trilogy')
RE_HC_SET_TITLE = re.compile(r'(?i)\b(trilogy|duology|quartet|quintet|series|saga|set|bundle|collection|books?\s*\d+\s*[-–]\s*\d+)\s*$')
RE_HC_SLUG = re.compile(r'hardcover\.app/books/([\w-]+)')

def hc_query(query, variables=None):
    """One GraphQL request. Returns the data dict or None. Raises SourceBlockedException on HTTP 429."""
    if HC_STATE['disabled']: return None
    if hc_usage_today() >= HC_DAILY_LIMIT - HC_DAILY_RESERVE:
        HC_STATE['disabled'] = f"own daily budget used ({HC_USAGE['requests']} of {HC_DAILY_LIMIT}, {'paid' if HARDCOVER_PAID else 'free'} plan)"
        logging.warning(f"        ⏭️ Hardcover {HC_STATE['disabled']}. Remaining books follow in the next runs.")
        return None
    throttle('hardcover')
    HC_STATE['requests'] += 1
    simulated = recorder.REPLAY_DIR or recorder.RECORD_DIR
    live_before = recorder._LAST_LIVE.get('api.hardcover.app') if simulated else None
    try:
        r = requests.post(HC_URL, json={'query': query, 'variables': variables or {}}, timeout=20,
                          headers={'authorization': f"Bearer {HARDCOVER_TOKEN}", 'content-type': 'application/json',
                                   'user-agent': 'abs-ratings (Audiobookshelf rating script)'})
    except requests.RequestException as e:
        logging.info(f"        ⚠️ Hardcover request failed: {e}")
        return None
    if not simulated or recorder._LAST_LIVE.get('api.hardcover.app') != live_before:  # only real (live) requests use the budget
        with IO_LOCK:
            hc_usage_today(); HC_USAGE['requests'] += 1
            if HC_USAGE['requests'] % 50 == 0: rw_json(HC_USAGE_FILE, HC_USAGE)
    burst = r.headers.get('X-Ratelimit-Remaining') or ''
    if burst.isdigit() and int(burst) <= 3: time.sleep(3)  # minute budget nearly used (e.g. another tool on the same token): let it refill
    left = r.headers.get('X-Ratelimit-Daily-Remaining') or ''
    if left.isdigit(): HC_STATE['daily_left'] = int(left)
    rst = next((v for k, v in r.headers.items() if 'reset' in k.lower() and 'ratelimit' in k.lower()), None)  # when the daily limit renews (if Hardcover tells)
    if rst: HC_STATE['reset'] = rst
    if r.status_code == 429: raise SourceBlockedException('HTTP 429')
    if r.status_code in (401, 403):
        HC_STATE['disabled'] = f"token rejected (HTTP {r.status_code})"
        logging.warning(f"        🛑 Hardcover {HC_STATE['disabled']}. Skipping Hardcover for the rest of this run.")
        return None
    if r.status_code != 200:
        logging.info(f"        ⚠️ Hardcover HTTP {r.status_code}: {r.text[:150]}")
        return None
    try: j = r.json()
    except ValueError: return None
    if j.get('errors'):
        msg = str(j['errors'])[:200]
        if re.search(r'(?i)jwt|token|unauthori', msg):
            HC_STATE['disabled'] = 'token rejected'
            logging.warning(f"        🛑 Hardcover rejects the token ({msg}). Skipping Hardcover for the rest of this run.")
        else: logging.info(f"        ⚠️ Hardcover error: {msg}")
        return None
    if j.get('data') is None:  # log check 2026-11-16: HTTP 200 without data (throttled?) - say what came back, count it as no answer
        logging.info(f"        ⚠️ Hardcover answer without data: {str(j)[:200]}")
        return None
    if HC_STATE['daily_left'] is not None and HC_STATE['daily_left'] < HC_DAILY_RESERVE:
        HC_STATE['disabled'] = 'daily request limit reached'
        logging.warning(f"        ⏭️ Hardcover daily request limit almost used up ({HC_STATE['daily_left']} left). Remaining books follow in the next runs.")
    return j.get('data') or {}

def hc_fetch_gr_ids(hc_id):
    """Search hits have no book_mappings: one small extra request."""
    try:
        data = hc_query("query($id:Int!){ books(where:{id:{_eq:$id}}, limit:1){ book_mappings(where:{platform_id:{_eq:1}}, limit:8){ external_id } } }", {'id': hc_id})
        return hc_goodreads_ids(((data or {}).get('books') or [{}])[0])
    except SourceBlockedException: raise
    except Exception: return []

def hc_series(meta, aud):
    """Series pairs the Hardcover hit is checked against: the ABS series, else Audible's (a new import often has none in ABS yet -
    2026-11-26 'The Remaining: Refugees' (#3) took Hardcover's book #1 because nothing said which number it is)."""
    own = [(x.get('name'), x.get('sequence')) for x in (meta.get('series') or []) if x.get('name')]
    return own or [(x.get('name'), x.get('part')) for x in ((aud or {}).get('meta_raw') or {}).get('series') or [] if isinstance(x, dict) and x.get('name')]

def hc_audible_crosscheck(hc, aud):
    """Is the Hardcover book the same book as the Audible product? Returns (ok, why). Title similar AND author matching; both missing = mismatch."""
    # F357 (parallel review round 13): clean_title cuts after ':' - 'The Remaining: Allegiance' = 'The Remaining: Aftermath' (1.15) also switched
    # off the other-number check. Not when both have a head and their tails differ
    ht_, at_ = str(hc.get('title') or ''), str(aud.get('title_raw') or '')
    tails_differ_ = ':' in ht_ and ':' in at_ and normalize_title_text(ht_.split(':', 1)[1]) != normalize_title_text(at_.split(':', 1)[1])
    # F358: the head-only score stays for 'same book' ('The Martian: A Novel' = 'The Martian: Classroom Edition'); only the other-number gate
    # below uses the score without it
    t_full_ = max(search_match_score(aud.get('title_raw') or '', hc.get('title') or '', ''), search_match_score(hc.get('title') or '', aud.get('title_raw') or '', aud.get('subtitle_raw')))
    t = max(title_similarity(clean_title(ht_), clean_title(at_)), t_full_)
    t_gate_ = t_full_ if tails_differ_ else t
    a = match_author(aud.get('authors_raw') or [], ', '.join(hc.get('authors') or [])) if (aud.get('authors_raw') and hc.get('authors')) else None
    if a is False and (non_latin_script(', '.join(aud.get('authors_raw') or [])) or non_latin_script(', '.join(hc.get('authors') or []))): a = None  # '理不尽な孫の手' = Rifujin na Magonote
    why = f"title {t:.2f}, author {'?' if a is None else '✓' if a else '✗'}"
    hw, aw = set(normalize_title_text(hc.get('title') or '').split()), set(normalize_title_text(aud.get('title_raw') or '').split())
    contained = bool(hw and aw and (hw <= aw or aw <= hw) and min(len(hw), len(aw)) >= 2)  # 'Ascendant Insanity' in 'An Outcast in Another World: Ascendant Insanity'
    # loop 2026-11-30 (F79): Hardcover's title is exactly the part after Audible's series prefix - also ONE word ('Straken' =
    # 'High Druid of Shannara: Straken'; the rating was dropped as 'another book of the author'). Author / number checks below still apply
    tail_ = re.split(r'\s*:\s*', aud.get('title_raw') or '')
    if not contained and len(tail_) >= 2 and normalize_title_text(tail_[-1]) and normalize_title_text(tail_[-1]) == normalize_title_text(hc.get('title') or ''):
        contained = True
    non_english = str((aud.get('meta_raw') or {}).get('language') or 'english').lower() not in ('english', 'en', 'eng')
    tied = hc.get('source') in ('ISBN', 'ASIN', 'manual link') and non_english  # identifier + non-English edition: a different title is a translation ('Shadow\'s Edge' = 'Am Rande der Schatten')
    # the Hardcover id was cached when an earlier run verified it (translations via edition titles); a German edition keeps its German title
    if hc.get('source') == 'cache' and non_english and a: tied = True
    alt_hit = any(title_similarity(clean_title(x), clean_title(aud.get('title_raw') or '')) >= 0.85 for x in hc.get('alts') or [])  # Hardcover lists the Audible title as an alternative title (translations)
    if alt_hit: why += ', Audible title is an alternative title on Hardcover'
    same_series = False
    for sn, sp in hc.get('series') or []:  # same series name AND same number on Hardcover and Audible ('Home Sweet Home' = 'Jake\'s Magical Market 3')
        for cs in (aud.get('meta_raw') or {}).get('series') or []:
            m_ = re.search(r'\d+(?:\.\d+)?', str(cs.get('part') or ''))
            if sn and sp is not None and m_ and float(m_.group(0)) == float(sp) and title_similarity(sn, cs.get('name') or '') >= 0.85: same_series = True
    if same_series: why += ', same series and number'
    # 2026-11-27 The Remaining 3 + 7: Hardcover's merged record 'The Remaining Allegiance' (#1, alternative titles of books 1-5) fit
    # only via an alternative title or the bare series name - Hardcover's book is ANOTHER number of the same Audible series. Not when
    # Hardcover's main title lies inside Audible's: then only the numbering differs ('The Old Republic: Revan' #3 = Audible #1 'Legends')
    other_n = sorted({str(sp) for sn, sp in hc.get('series') or [] for cs in (aud.get('meta_raw') or {}).get('series') or []
                      if sn and sp is not None and (m_ := re.search(r'\d+(?:\.\d+)?', str(cs.get('part') or '')))
                      and float(m_.group(0)) != float(sp) and title_similarity(sn, cs.get('name') or '') >= 0.85})
    # F269 (parallel review round 4): 'Death: Genesis 7' vs 'Death: Genesis 12' scored 1.15 on the heads ('Death') - titles equal up to
    # their numbers, the numbers different = another volume (its rating line stood in the book's description)
    nn_ = lambda x: re.sub(r'\s+', ' ', re.sub(r'\d+', ' ', normalize_title_text(x or ''))).strip()
    num_diff_ = bool(nn_(hc.get('title')) and nn_(hc.get('title')) == nn_(aud.get('title_raw'))
                     and re.findall(r'\d+', normalize_title_text(hc.get('title') or '')) != re.findall(r'\d+', normalize_title_text(aud.get('title_raw') or '')))
    tied_id_ = tied and hc.get('source') in ('ISBN', 'ASIN', 'manual link')  # F278: a CACHED id waives only the title, not the number checks
    if other_n and not same_series and not tied_id_ and not (non_english and not tied) and (t_gate_ < 0.95 or num_diff_ or tied) and not (hw and aw and hw <= aw):
        return False, why + f", other number of the same series on Hardcover (#{'/'.join(other_n)})"
    # another volume (2026-11-09, library: 'Throne Hunters 4' cached as 'Throne Hunters: Throne Hunters, Book 1'): both titles carry a
    # volume number and they share none -> not the same book, whatever the title score says (containment counts 'Throne Hunters')
    va, vh = extract_volume(aud.get('title_raw') or ''), extract_volume(hc.get('title') or '')
    if va and vh and not (va & vh) and not same_series and not tied_id_ and not alt_hit:  # F278
        return False, why + f", other volume ({'/'.join(sorted(vh))} vs {'/'.join(sorted(va))})"
    if tied: why += ', tied by ' + hc['source']
    elif contained and t < 0.7: why += ', title words contained'
    return (a is not False and (t >= 0.7 or contained or tied or same_series or alt_hit)), why

def hc_goodreads_ids(book):
    """Goodreads book IDs Hardcover knows for this book (one per edition; the rating belongs to the work, any edition page shows it)."""
    return [m["external_id"] for m in (book or {}).get("book_mappings") or [] if str(m.get("external_id", "")).isdigit()]

def hc_target_titles(aud, search_title, title, abs_subtitle=None, series=None):
    """Titles a Hardcover hit is compared with. The first one is also the search query (unchanged).
    Added for comparison only: 'Title: Subtitle' (Hardcover search documents store the subtitle inside the title:
    'A Book Forged in Hell: Spinoza's Scandalous Treatise ...') and the book title after a numbered series prefix
    ('The Princess Diaries, Volume VII: Party Princess' -> 'Party Princess', how Hardcover lists it)."""
    aud = aud or {}
    out = [aud.get('title_raw'), search_title, title]
    if aud.get('title_raw') and aud.get('subtitle_raw'): out.append(f"{aud['title_raw']}: {aud['subtitle_raw']}")
    if title and abs_subtitle: out.append(f"{title}: {abs_subtitle}")
    # audit 2026-11-28 ('The Royal Ranger: The Red Fox Clan': Hardcover lists 'The Red Fox Clan', #2 of 'Ranger's Apprentice: The Royal
    # Ranger' - the full title fit only as alternative title and was rejected as another volume): the part after a SERIES name prefix
    ser_names = [str(x.get('name') or x.get('title') or '') for x in list((aud.get('meta_raw') or {}).get('series') or []) + list(series or [])
                 if isinstance(x, dict)]
    for t in (aud.get('title_raw'), title):
        m = re.match(r'^(.+?):\s*(.+)$', t or '')
        if m and extract_volume(m.group(1)) and len(m.group(2).strip()) >= 6 and not extract_volume(m.group(2)):
            out.append(m.group(2).strip())
        elif m and len(m.group(2).strip()) >= 6 and len(normalize_title_text(m.group(1))) >= 4 and any(
                f" {normalize_title_text(m.group(1))} " in f" {normalize_title_text(n)} " for n in ser_names if n):
            out.append(m.group(2).strip())
    return list(dict.fromkeys(t for t in out if t))

def hc_year_plausible(year, edition_years, light_novel=False):
    """Hardcover's release_year can come from ONE wrongly merged edition (check 2026-11-15: He Who Fights with Monsters 7 = 2006, all
    other editions 2022; The Fellowship of the Ring = 1937, every edition 1954). Not plausible: no edition within a year of it, or a single
    edition more than 5 years before every other one. Without edition data the year is taken.
    F457 (shadow test 2026-12-03 P5, Tanya the Evil 3-6 kept Audible's 2022 / 2023): for a translated LIGHT NOVEL Hardcover's release_year is
    the Japanese original (F131) and its editions are mostly the translation, years later (the original listed once or not at all) - a
    year before every listed edition counts (at most 10 years before the first)."""
    if not edition_years: return True
    near = sum(1 for y in edition_years if abs(y - int(year)) <= 1)
    later = [y for y in edition_years if y > int(year) + 1]
    if light_novel and all(y >= int(year) - 1 for y in edition_years) and min(edition_years) - int(year) <= 10: return True
    return near > 0 and not (near == 1 and len(edition_years) >= 2 and later and min(later) - int(year) > 5)

def hc_plausible_year(year, edition_years, aud_year, min_eds=10, share=0.8):
    """The year for a book whose Hardcover release_year is implausible (hc_year_plausible False) AND whose editions agree: one year (and
    the next) carries >= min_eds editions and >= share of all dated ones, the stray year at most one (The Traitor 1998: 10 of 11 = 2023;
    The Evening and the Morning 1999: 33 of 34 = 2020). Loop 2026-11-29: a looser first version would have moved 'How Do You Live?'
    1937 -> 2021 (4 recent editions, the 1937 original listed once) and Heir to the Empire 1991 -> 2011 - old books and translations
    have few listed editions; without such a clear majority nothing changes. Never after Audible's release. Or None."""
    try: year = int(year); ay = int(aud_year) if aud_year else None
    except (TypeError, ValueError): return None
    ys = [y for y in edition_years or [] if 1400 < y]
    if not ys or sum(1 for y in ys if abs(y - year) <= 1) > 1: return None
    best = max(sorted(set(ys)), key=lambda y0: sum(1 for y in ys if y0 <= y <= y0 + 1))
    n_ = sum(1 for y in ys if best <= y <= best + 1)
    if n_ < min_eds or n_ < share * len(ys) or (ay and best > ay): return None
    return best

def hc_majority_year(year, edition_years, aud_year=None, min_eds=10, share=0.6, factor=5):
    """loop 2026-11-30 (F77): Hardcover's release_year rests on one or two stray editions while a LATER year carries the clear majority
    (Royal Assassin 1992: 1 edition vs 1996: 36; Illuminae 2013 vs 2015: 26 of 30; The Lost Colony 2001 vs 2006; Children of Hurin 2001
    vs 2007). hc_year_plausible lets them pass (an edition sits at the year, the next one <= 5 years later). Taken: >= min_eds editions
    in two years, >= share of all dated ones and >= factor x the editions at Hardcover's year; the year with the most editions of that
    window (Dreams of Gods & Monsters 2013 x1 / 2014 x18 -> 2014); never after Audible's release. Library simulation: 17 books, all right."""
    try: year = int(year); ay = int(aud_year) if aud_year else None
    except (TypeError, ValueError): return None
    ys = [y for y in edition_years or [] if 1400 < y]
    if not ys: return None
    c0 = sum(1 for y in ys if abs(y - year) <= 1)
    if c0 > 2: return None
    win = lambda y0: sum(1 for y in ys if y0 <= y <= y0 + 1)
    best = max(sorted(set(y for y in ys if y > year + 1)) or [None], key=lambda y0: win(y0) if y0 else -1)
    if best is None: return None
    nb = win(best)
    if nb < min_eds or nb < share * len(ys) or nb < factor * c0: return None
    fy = max((best, best + 1), key=lambda y0: (sum(1 for y in ys if y == y0), -y0))
    return None if (ay and fy > ay) else fy

def hc_editions_first_year(year, edition_years, min_eds=3):
    """Hardcover's release_year can be LATER than the book's editions (import check 2026-11-29: 'Prince Caspian' = 1956 with 39 editions
    dated 1951): a book is never first released after its editions. Returns the earliest year that at least min_eds editions carry when
    it lies more than a year before release_year, else None. Editions only LATER than release_year are hc_year_plausible's case (a
    translation's editions can all be later than the original)."""
    if not edition_years or not str(year).isdigit(): return None
    year = int(year); ys = [y for y in edition_years if 1400 < y]
    for y0 in sorted(set(ys)):
        if y0 >= year - 1: return None
        # (loop 2026-11-29: Grave Peril 2001 with 12 editions, 3 wrongly dated 1995; The Druid of Shannara 1991: 12, 3 x 1982 - the earlier
        # year needs MORE editions than Hardcover's own year: Prince Caspian 25 x 1951 vs 1 x 1956, Metro 2034 23 x 2009 vs 3 x 2012)
        if sum(1 for y in ys if y == y0) >= min_eds and sum(1 for y in ys if y == y0) > sum(1 for y in ys if abs(y - year) <= 1): return y0
    return None

ASIAN_ORIGINAL_LANGS = {'japanese', 'korean', 'chinese', 'mandarin'}


def is_light_novel(genres, hc=None, titles=(), summary=None, publisher=None):
    """F131 (user 2026-12-01: translated light novels carry the ORIGINAL release year, 'Tanya the Evil' 1 = 2013 in Japan, not the 2018
    English edition): the book is a light novel (genre 'Light Novel'). F426 (user 2026-12-03, no file tags): or its evidence says so
    (abs_series.genre_hints: text, light-novel publisher, Hardcover's votes - hc = Hardcover result or its votes). The year step passes
    only the genres: the book step writes 'Light Novel' from text / publisher / earlier votes before it (meta follows the write, F201)."""
    from abs_series import genre_key as _gk, genre_hints as _gh, hint_votes as _hv
    if any(isinstance(g, str) and _gk(g) == 'lightnovel' for g in genres or []): return True
    v_ = hc.get('genre_votes') if isinstance(hc, dict) and 'genre_votes' in hc else hc
    return 'Light Novel' in _gh(titles, summary, publisher, _hv(v_) if isinstance(v_, list) else v_ if isinstance(v_, dict) else None)


def hc_year_language_ok(hc_data, year, book_lang, light_novel=False):
    """An English book's first-release year must come from an edition that is not only a translation (audit 2026-11-28, 'The Crown
    Tower': Hardcover's 2011 = one Polish paperback dated 2011-01-01, every English edition 2013). Asked only when ONE edition carries
    that year (one extra Hardcover request); no answer = no change (F68). F131: for a light novel the Japanese / Korean / Chinese
    original edition IS the first release."""
    if book_lang != 'English' or not hc_data or not hc_data.get('id') or not str(year).isdigit(): return True
    n_y, n_all = sum(1 for y in hc_data.get('edition_years') or [] if y == int(year)), len(hc_data.get('edition_years') or [])
    if not n_y or (n_y > 2 and n_y >= 0.3 * n_all): return True  # F357: also 2 editions of that year (Polish paperback + ebook)
    # F447 (shadow test 2026-12-03, 95 books: Small Gods 1992 'only from an estonian, polish ... edition'): 60 editions in Hardcover's own
    # order missed the English ones of that year - only the editions of the year itself are asked
    y_ = int(year)
    d = hc_query("query($id:Int!){ editions(where:{book_id:{_eq:$id}, release_date:{_gte:\"%d-01-01\", _lte:\"%d-12-31\"}}, limit:60){ release_date language{ language } } }" % (y_, y_),
                 {'id': int(hc_data['id'])})
    if not d or d.get('editions') is None:
        # loop 2026-11-29 (The Crown Tower 2013 -> 2011 planned again in a full dry run: the edition request got no answer and the year
        # of the ONE Polish edition was taken): no answer = no change - the next run asks again
        logging.info(f"        ⏭️ Year {year} not taken now: Hardcover's editions could not be asked (next run)"); return False
    eds = [e for e in ((d or {}).get('editions') or []) if str((e or {}).get('release_date') or '')[:4] == str(year)]
    langs = {str(((e or {}).get('language') or {}).get('language') or '').strip().lower() for e in eds}
    if not eds or '' in langs or 'english' in langs: return True
    if light_novel and langs & ASIAN_ORIGINAL_LANGS: return True  # F131: the original edition of a translated light novel
    logging.info(f"        ⏭️ Year {year} not taken: Hardcover has it only from a {', '.join(sorted(langs))} edition")
    return False

def hc_year_skip_reason(hy, hy_ok, aud_year, edition_years, cur_year, light_novel, ln_genre, locked, skip_meta):
    """F456 (shadow test 2026-12-03 P5): why the cross-checked Hardcover year was not taken - every skip of the year block gets a log line
    (Tanya the Evil 3-6 kept Audible's 2022 without a word). None = no skip to report (taken, the same year, or hc_year_language_ok said why)."""
    cy = str(cur_year or '').strip()
    if not hy: return "Hardcover has no year for the book" if not cy else None
    if str(hy) == cy: return None
    if not hy_ok: return 'the Hardcover hit is not close enough to this book (title / edition)'
    if not (str(hy).isdigit() and 1400 < int(hy) <= datetime.now().year): return 'no valid year'
    if aud_year and str(aud_year).isdigit() and int(hy) > int(aud_year): return f"later than Audible's release of this recording ({aud_year})"
    if not hc_year_plausible(hy, edition_years, light_novel):
        return f"it fits none of its editions ({', '.join(str(y) for y in sorted(set(edition_years or []))[:8])}{' ...' if len(set(edition_years or [])) > 8 else ''})"
    if ln_genre and cy.isdigit() and int(hy) > int(cy): return f"a light novel's year never moves later ({cy})"
    if locked: return 'lock_year'
    if skip_meta: return 'metadata sync skipped for this book'
    return None


def series_neighbour_years(lib_id, key, series):
    """F623 (year loop round 1, 2026-12-08): the years of the nearest numbered volumes before / after this book in its series, from the
    library listing (SERIES_BOOKS, whole numbers only - a prequel #0.5 or novella #2.5 is often written later). Several series: the
    strictest bounds. (prev_year, next_year), None where the series has no such volume with a clean year."""
    lo = hi = None
    for s_ in series or []:
        nm_ = str((s_ or {}).get('name') or '').strip() if isinstance(s_, dict) else ''
        q_ = str((s_ or {}).get('sequence') or '').strip() if isinstance(s_, dict) else ''
        if not nm_ or not re.fullmatch(r'\d+(?:\.\d+)?', q_): continue
        q_ = float(q_); prev_, next_ = None, None
        for b_ in SERIES_BOOKS.get((lib_id, nm_.lower())) or []:
            n_, y_ = str(b_.get('num') or '').strip(), str(b_.get('year') or '').strip()
            if b_.get('key') == key or not re.fullmatch(r'\d+', n_) or not re.fullmatch(r'\d{4}', y_): continue
            n_, y_ = float(n_), int(y_)
            if n_ < q_ and (prev_ is None or n_ > prev_[0] or (n_ == prev_[0] and y_ > prev_[1])): prev_ = (n_, y_)
            if n_ > q_ and (next_ is None or n_ < next_[0] or (n_ == next_[0] and y_ < next_[1])): next_ = (n_, y_)
        if prev_: lo = max(lo, prev_[1]) if lo is not None else prev_[1]
        if next_: hi = min(hi, next_[1]) if hi is not None else next_[1]
    return lo, hi


def hc_year_relaxed(hy, cur_year, aud_year, hy_ok, plausible, cc_why, edition_years, neighbours, hc_title='', title=''):
    """F623 (year loop round 1, 2026-12-08, audit: 28 books kept Audible's year of the recording because ONE Hardcover check failed -
    Die Furcht des Weisen 1 2012 / The Wise Man's Fear 2011, Brennende Spiegel 2020 / The Burning White 2019, Artemis Fowl 2004 / 2001, How
    to Break a Dragon's Heart 2013 / 2009, Secrets of the Deep 2024 / 2016). The cross-checked Hardcover year is still taken when ALL hold:
    the year in ABS is exactly Audible's release of this recording and Hardcover's is EARLIER (never after that release - the rule of
    2026-11-15); the author agrees; exactly one of the two year checks failed:
      - the title check (translation / Hardcover's long title): the cross-check tied the work by series AND number, the cached id of a
        translation or Audible's title as Hardcover's alternative title; not a collection; the series neighbours (if any) agree;
      - the edition check (one early edition, the rest = the recording's year): an edition of that year exists, the cross-check confirmed
        series AND number, and BOTH neighbouring volumes are in the library and frame it (Mission of Honor 2001 between 2005 and 2012,
        BuyMort 2016, Make Me King 2000, The Last Shadow 2008 with no next volume stay rejected).
    Neighbours = series_neighbour_years (prev, next): the year must lie within prev - 1 .. next + 1. Returns a short why or None."""
    try: hy_, cy_, ay_ = int(str(hy).strip()), int(str(cur_year).strip()), int(str(aud_year).strip())
    except (TypeError, ValueError): return None
    if not (1400 < hy_ < cy_ == ay_) or 'author ✓' not in str(cc_why or '') or bool(hy_ok) == bool(plausible): return None
    lo, hi = neighbours if neighbours else (None, None)
    if (lo is not None and hy_ < lo - 1) or (hi is not None and hy_ > hi + 1): return None
    cw_ = str(cc_why or '')
    same_ = ', same series and number' in cw_
    if not hy_ok:
        if not (same_ or ', tied by ' in cw_ or 'Audible title is an alternative title on Hardcover' in cw_): return None
        if RE_HC_COLLECTION_TITLE.search(str(hc_title or '')) and not RE_HC_COLLECTION_TITLE.search(str(title or '')): return None
        return 'title check waived: ' + ('same series and number' if same_ else 'translation tied to the work' if ', tied by ' in cw_ else "Audible's title is Hardcover's alternative title") \
            + (f", series neighbours {lo or '-'} / {hi or '-'}" if (lo or hi) else '')
    if not same_ or lo is None or hi is None or not any(abs(int(y) - hy_) <= 1 for y in edition_years or [] if str(y).isdigit()): return None
    return f"edition check waived: an edition of {hy_}, same series and number, between the volumes before / after ({lo} / {hi})"


# F448: Hardcover main titles of a collection / set - their year is not the year of one book in them ('Graveyard Shift, and Other Stories ...')
RE_HC_COLLECTION_TITLE = re.compile(r'(?i)\b(stories|collection|omnibus|anthology|box(?:ed)? set|boxset|trilogy|duology|books?\s*\d+\s*[-–&]\s*\d+)\b')


def hc_year_title_ok(hc, title, aud_title=None, cc_why=''):
    """The Hardcover hit is close enough to take its year (check after the first real run 2026-11-15: a title search can land on another
    book that lists this title as an alternative - 'Dragonsblood' -> Dragon's Kin 2003): an ASIN / ISBN / manual match or a close title.
    F448 (shadow test 2026-12-03, 25 translations: Die unendliche Geschichte 1979 -> 2013, Alice im Wunderland 1865 -> 2009, the German
    Tolkien, Night Angel, Licht-Saga): also the hit found by an EDITION title, and the hit whose ALTERNATIVE title is Audible's title with
    the author confirmed (the cross-check said so) - not when Hardcover's main title is a collection / set of books."""
    ht = str((hc or {}).get('title') or '')
    if (hc or {}).get('source') in ('ASIN', 'ISBN', 'manual link'): return True
    if max(title_similarity(title, ht), title_similarity(aud_title or '', ht) if aud_title else 0) >= 0.75 \
            or search_match_score(title, ht, None) >= 0.85: return True  # loop 2026-11-29 'Syl: Catalysis' = 'Syl: Catalysis: A Monster ...'
    if RE_HC_COLLECTION_TITLE.search(ht) and not RE_HC_COLLECTION_TITLE.search(f"{title} {aud_title or ''}"): return False
    if (hc or {}).get('source') == 'edition title': return True
    return 'alternative title on Hardcover' in str(cc_why or '') and 'author ✓' in str(cc_why or '')


def hc_fill_year(hc, aud_year, lib_ok, light_novel, book_lang):
    """F440 (shadow test 2026-12-03, 85 books without an ASIN or with another edition only: Addie LaRue, Anathem, Slewfoot ...): the year
    of a SURE Hardcover match (hc_sure_match) for a book whose year is EMPTY, when the Audible cross-check did not run - the checks of the
    cross-check path (first-edition / majority repair, plausible, never after Audible's release of an edition, not only a translation's
    year). Returns the year (int) or None."""
    hy = (hc or {}).get('year'); eys = (hc or {}).get('edition_years')
    if not str(hy or '').isdigit(): return None
    if lib_ok and (e_ := hc_editions_first_year(hy, eys)): hy = e_
    elif lib_ok and not light_novel and (m_ := hc_majority_year(hy, eys, aud_year)): hy = m_
    hy = int(hy)
    if not 1400 < hy <= datetime.now().year: return None
    if aud_year and str(aud_year).isdigit() and hy > int(aud_year): return None
    if not hc_year_plausible(hy, eys, light_novel): return None  # F457
    return hy if hc_year_language_ok(hc, hy, book_lang, light_novel) else None

def hc_result(book, source):
    return {'gr_ids': hc_goodreads_ids(book), 'id': book.get('id'), 'slug': book.get('slug'), 'url': f"https://hardcover.app/books/{book.get('slug')}",
            'val': book.get('rating'), 'count': int(book.get('ratings_count') or 0), 'source': source, 'title': book.get('title'),
            'authors': [a for a in hc_authors(book) if a], 'contributions': book.get('contributions') or [], 'year': book.get('release_year'),
            'edition_years': sorted(int(e['release_date'][:4]) for e in (book.get('editions') or []) if re.match(r'\d{4}', str((e or {}).get('release_date') or ''))),
            'alts': [t for t in (book.get('alternative_titles') or []) if t],
            'description': str(book.get('description') or '').strip(),
            'genre_votes': [(str(t.get('tag') or '').strip(), int(t.get('count') or 0)) for t in ((book.get('cached_tags') or {}).get('Genre') or [])[:15] if isinstance(t, dict)],
            'series': [(re.sub(r'\s*\([^)]*\)\s*$', '', ((book.get('featured_series') or book.get('cached_featured_series') or {}).get('series') or {}).get('name') or ''),
                        (book.get('featured_series') or book.get('cached_featured_series') or {}).get('position'))]}

def hc_agrees_number(key, series_name, number):
    """Hardcover's featured series of the book (bulk prefetch) is this series with this number."""
    b = HC_PREFETCH.get((HC_CACHE.get(key) or {}).get('id'))
    fs = (b or {}).get('featured_series') or (b or {}).get('cached_featured_series') or {}
    name, pos = re.sub(r'\s*\([^)]*\)\s*$', '', ((fs.get('series') or {}).get('name') or '')), fs.get('position')
    try: same_n = pos is not None and float(pos) == float(number)
    except (TypeError, ValueError): same_n = False
    return bool(name and same_n and title_similarity(name, series_name or '') >= 0.85)

def hc_authors(book):
    """Hardcover's AUTHORS of a book (contributors with another role - illustrator, translator, 'Contributor' - are left out)."""
    cs = [c for c in (book.get('contributions') or []) if (c or {}).get('contribution') in (None, '', 'Author')]
    return [n_ for c in cs if (n_ := ((c or {}).get('author') or {}).get('name'))] or book.get('author_names') or []  # F234: null authors left out

def hc_learn_roles(book):
    """Names Hardcover lists with ANOTHER role than author on a verified book -> role names (REMOVE_ROLE_CREDITS removes them from the ABS
    author field when a real author remains; a name that is somewhere the first author is never removed)."""
    authors = {author_key_s(a) for a in hc_authors(book) if a}
    for c in book.get('contributions') or []:
        role, name = (c or {}).get('contribution'), ((c or {}).get('author') or {}).get('name')
        if name and role and role != 'Author' and author_key_s(name) not in authors:
            ROLE_NAMES.add(name)

def author_key_s(n):
    from abs_series import author_key
    return author_key(n)

def is_role_name(name):
    """The name was credited with a role (illustrator, translator, editor, ...) on Audible or Hardcover (role_credits.json) - also when
    a word is doubled or in another order ('Mitz Mitz Vah' on Slime = 'Mitz Vah - illustrator')."""
    from abs_series import role_base
    toks = lambda n: frozenset(re.findall(r'[a-z0-9]+', fold_accents(role_base(n or '')).lower()))
    t = toks(name)
    return bool(t) and any(toks(n) == t for n in tuple(ROLE_NAMES))

def hc_prefetch(keys):
    """Refresh all cached books of this run in bulk (100 per request) instead of one request per book."""
    ids = sorted({HC_CACHE[k]['id'] for k in keys if HC_CACHE.get(k, {}).get('id')})
    for i in range(0, len(ids), 100):
        try: data = hc_query(f"query($ids:[Int!]){{ books(where:{{id:{{_in:$ids}}}}){{ {HC_BOOK_FIELDS} }} }}", {'ids': ids[i:i + 100]})
        except SourceBlockedException: break
        for b in (data or {}).get('books') or []: HC_PREFETCH[b['id']] = b
    if ids: logging.info(f"Hardcover: {len(HC_PREFETCH)}/{len(ids)} cached books refreshed in bulk.")

def hc_title_score(targets, book, extra_names=(), pure=False):
    """Best title similarity between our titles and the Hardcover title (with/without subtitle, alternative titles,
    edition title). pure=True: plain ratio without the containment bonus ('Dragon Heart' vs 'Dragon Heart: Final')."""
    names = [book.get('title') or '']
    if book.get('subtitle'): names.append(f"{book['title']}: {book['subtitle']}")
    names += [t for t in (book.get('alternative_titles') or []) if isinstance(t, str)][:15]
    names += [t for t in extra_names if t]
    best = 0.0
    for t in targets:
        for n in names:
            n = html_lib.unescape(n)
            if pure:
                a_, b_ = normalize_title_text(t), normalize_title_text(n)
                sc = difflib.SequenceMatcher(None, a_, b_).ratio() if a_ and b_ else 0.0
            else: sc = title_similarity(t, n)
            best = max(best, sc)
    return best

def hc_part_of_ours(targets, book):
    """The Hardcover book fits only via an alternative title that names it a PART of our book ('The Green Mile, Part 5 : Night Journey'
    for 'The Green Mile', 'X, Teil 5: ...', 'X, Volume 2: ...') while our title has no such number: a part, not our book."""
    if hc_title_score(targets, {**book, 'alternative_titles': []}, (), True) >= 0.85: return False
    lite = lambda x: re.sub(r'\s+', ' ', re.sub(r'[^\w]+', ' ', fold_accents(x or '').lower())).strip()  # keeps 'part' (normalize_title_text drops it)
    for t in targets:
        nt = lite(clean_title(t) or t)
        if not nt or re.search(r'(?i)\b(?:part|teil|volume|vol|book|band|episode)\s*\d', t or ''): continue
        for a in (book.get('alternative_titles') or [])[:15]:
            na = lite(html_lib.unescape(a)) if isinstance(a, str) else ''
            if na.startswith(nt + ' ') and re.match(r'(?:part|teil|volume|vol|book|band|episode)\s*\d', na[len(nt) + 1:]): return True
    return False

def hc_series_check(book, abs_series):
    """True/False if Hardcover's main series is one of the ABS series and the number matches/differs, else None."""
    fs = book.get('featured_series') or book.get('cached_featured_series') or {}
    pos, name = fs.get('position'), re.sub(r'\s*\([^)]*\)\s*$', '', ((fs.get('series') or {}).get('name') or ''))
    if pos is None or not name: return None
    verdict = None
    for s_name, seq in abs_series:  # a book can be in several orders ('[publication order]', '[chronological order]')
        if s_name and seq and title_similarity(s_name, name) >= 0.85:
            try:
                if float(seq) == float(pos): return True
                verdict = False
            except (TypeError, ValueError): pass
    return verdict

def hc_words_contained(targets, book):
    """All words of one of our titles appear in the Hardcover title ('Conquest' in 'Life Reset: Conquest')."""
    names = [f"{book.get('title') or ''} {book.get('subtitle') or ''}"]
    return any(set(normalize_title_text(t).split()) <= set(normalize_title_text(n).split()) for t in targets for n in names if normalize_title_text(t))

def hc_exact_title_kin(targets, authors, docs, skip_ids=()):
    """A search hit whose MAIN title is exactly one of our titles and whose author shares a family name with ours but is another person
    (Todd McCaffrey's 'Dragonsblood' for our 'Anne McCaffrey'). Returns its title or None."""
    fam = lambda n: (re.findall(r"[a-z']+", fold_accents(str(n or '')).lower()) or [''])[-1]
    ours = {fam(a) for a in authors or [] if fam(a)}
    want = {normalize_title_text(clean_title(t)) for t in targets or [] if t}
    for d in docs:
        if d.get('id') in skip_ids or normalize_title_text(clean_title(d.get('title') or '')) not in want: continue
        da = [a for a in hc_authors(d) if a]
        # same family name, but another person (the same author's exact-title book was rejected for another reason: 'The Hidden Kingdom')
        if ours & {fam(a) for a in da} and not match_author(authors, ', '.join(da)): return d.get('title')
    return None

def hc_acceptable(targets, authors, book, min_score, abs_series=(), extra_names=(), pure=False):
    """Same strict rules as the other sources. Returns (ok, score, reason).
    pure=True is the title search: stricter, because the hit is not tied to our ASIN/ISBN."""
    # A Hardcover book without any author entry cannot contradict us; for ASIN/ISBN-tied hits (not a title search) the identifier decides.
    if authors and (hc_authors(book) or pure) and not match_author(authors, ', '.join(a for a in hc_authors(book) if a)):
        return False, 0, f"author {hc_authors(book)[:3]}"
    series_ok = hc_series_check(book, abs_series)
    fs = book.get('featured_series') or book.get('cached_featured_series') or {}
    score = hc_title_score(targets, book, extra_names, pure)
    # Series numbers often differ between ABS and Hardcover (reading order, part/volume schemes), so a different
    # number only rejects if the title is not clearly the same ('Dragon Heart' vs 'Dragon Heart: Final')
    if series_ok is False and score < 0.95:
        return False, score, f"series number #{fs.get('position')} vs ABS {[q for _, q in abs_series if q]}, title score {score:.2f}"

    # Same series and same number confirm the book even if ABS only has a series name as title.
    # For search hits, our title words must also appear in the Hardcover title.
    series_confirms = bool(series_ok) and (not pure or hc_words_contained(targets, book))
    if score < min_score and not series_confirms: return False, score, f"title score {score:.2f}"
    ours, theirs = set().union(*(extract_volume(t) for t in targets)), extract_volume(f"{book.get('title') or ''} {book.get('subtitle') or ''}")
    if ours and theirs and not ours & theirs and not series_ok: return False, score, f"volume {sorted(theirs)} vs {sorted(ours)}"
    # Library check 2026-11-05 (Phase C): number contradictions the title score did not see
    abs_nums = set()
    for _, q in abs_series:
        try: abs_nums.add(str(float(q)).rstrip('0').rstrip('.'))
        except (TypeError, ValueError): pass
    # only numbers below 1000 (years like 2026 are no volumes); Hardcover: the MAIN title only (subtitles carry series counts)
    nz = lambda xs: {str(float(x)).rstrip('0').rstrip('.') for x in xs if re.fullmatch(r'\d+(\.\d+)?', str(x)) and float(x) < 1000}
    h_main = nz(extract_volume(book.get('title') or ''))
    abs_t = HC_CTX.get('title') or ''
    abs_title_nums = nz(extract_volume(abs_t))  # the ABS (search) title, not Audible's
    if abs_title_nums and h_main and not abs_title_nums & h_main:  # ABS title 'Vol. 5' vs Hardcover 'Vol. 4' (even if a wrong ABS series number agrees)
        return False, score, f"volume in the title {sorted(h_main)} vs ABS title {sorted(abs_title_nums)}"
    if h_main and abs_nums and not nz(ours) and not h_main & abs_nums:  # 'Defiance of the Fall 3' for ABS series #1
        return False, score, f"Hardcover title volume {sorted(h_main)} vs ABS series {sorted(abs_nums)}"
    part = lambda t: set(re.findall(r'(?i)\bpart\s*(\d+)', t or ''))
    if part(abs_t) and part(book.get('title')) and not part(abs_t) & part(book.get('title')):  # 'Part 1 Volume 1' vs 'Part 5 Volume 1'
        return False, score, "part numbers differ"
    if series_ok is False:  # same series, another number:
        sname = ((fs.get('series') or {}).get('name') or '')
        if sname and not h_main and title_similarity(clean_title(book.get('title') or ''), sname) >= 0.9:  # the Hardcover title is only the series name (no number)
            return False, score, f"Hardcover title is the series name, number #{fs.get('position')} differs"
        if HC_CTX.get('lang') == 'English' and hc_title_score(targets, {**book, 'alternative_titles': []}, extra_names, pure) < min_score:
            # fits only via an alternative title (English book: no translation that would explain another title and numbering)
            return False, score, f"only an alternative title fits and #{fs.get('position')} is another volume of the series"
    # Our title has a number but the Hardcover title has none ('Reborn as the Villain's Lackey, Volume 2' vs the first book)
    if pure and all(extract_volume(t) for t in targets) and not theirs and not series_ok: return False, score, f"no volume number on Hardcover (ours: {sorted(ours)})"
    if (m := RE_HC_SET_TITLE.search(book.get('title') or '')) and not any(RE_HC_SET_TITLE.search(t) for t in targets):
        return False, score, f"whole series ('{m.group(0)}')"
    found_text = f"{book.get('title') or ''} {book.get('subtitle') or ''}"
    if (m := RE_HC_SPECIAL.search(found_text)) and not any(RE_HC_SPECIAL.search(t) for t in targets) and not (
            not RE_HC_SPECIAL.search(book.get('title') or '') and (book.get('ratings_count') or 0) >= 100
            and any(normalize_title_text(clean_title(t)) == normalize_title_text(book.get('title') or '') for t in targets)):
        # exception: the label is only in the SUBTITLE of the main book (Hardcover lists 'Harry Potter and the Prisoner of Azkaban'
        # with the subtitle 'Collector's Edition', 1000s of ratings) and the title is exactly ours -> the work itself, not an edition
        return False, score, f"other format ('{m.group(0)}')"
    if (m := RE_HC_EDITION.search(found_text)) and not any(RE_HC_EDITION.search(t) for t in targets) and not (
            not RE_HC_EDITION.search(book.get('title') or '') and (book.get('ratings_count') or 0) >= 100):
        return False, score, f"special edition ('{m.group(0)}')"  # F364: 'The Hidden Kingdom: Special Edition' (0 ratings) won
    if book.get('compilation') and not any(RE_HC_SPECIAL.search(t) for t in targets):
        # 'Midnight Tides' is flagged as compilation because Parts 1+2 exist separately, but it sits as ONE book (single position) in its series
        pos = fs.get('position')
        single = isinstance(pos, (int, float)) and float(pos).is_integer()
        # audit 2026-11-28 ('The Green Mile': the complete edition IS a compilation of its six parts on Hardcover - rejected, so part 5
        # 'Night Journey' won via its alternative title): the compilation whose MAIN title is exactly ours is our book
        exact_ = (book.get('ratings_count') or 0) >= 100 and any(normalize_title_text(clean_title(t)) == normalize_title_text(book.get('title') or '') for t in targets if t)
        if not (score >= 0.99 and (single or exact_)): return False, score, "compilation"
    if why_o_ := hc_other_work(targets, book, abs_series): return False, score, why_o_  # F443
    return True, max(score, 1.0 if series_confirms else 0), ''

# F443: spin-off / adaptation words in a Hardcover main title ('So I'm a Spider, So What? Ex, Vol. 1'); manga / comic are RE_HC_SPECIAL's
RE_HC_SPINOFF = re.compile(r'(?i)\b(ex|gaiden|side[- ]stor(?:y|ies)|spin[- ]?off|anthology|art ?book|fan ?book)\b')


def hc_other_work(targets, book, abs_series=()):
    """F443 (shadow test 2026-12-03): the Hardcover book is another work than ours although title and author fit. Returns the reason or ''.
    (a) its main title has a spin-off word none of our titles has ('So I'm a Spider, So What? Ex, Vol. 1' for Vol. 1 - via the ASIN);
    (b) its main title is ours plus a volume number while none of our titles has one: another volume when the book has a numbered series
    (hc_acceptable), any number but 1 when the series has no number ('Casual Farming 2' for 'Casual Farming'), any number when the book
    has no series at all - a numbered volume of a standalone is an adaptation ('Weathering With You, Vol. 1' = the manga);
    (c) its main title is ours joined with another title ('Die Abenteuer des Tom Sawyer und Huckleberry Finn' for 'Die Abenteuer des Tom
    Sawyer')."""
    h = str((book or {}).get('title') or '')
    hn = normalize_title_text(h)
    tn = [t for t in dict.fromkeys(normalize_title_text(x) for t in targets or [] if t for x in (t, clean_title(t))) if t]
    if not hn or not tn or hn in tn: return ''
    if (m := RE_HC_SPINOFF.search(h)) and not any(RE_HC_SPINOFF.search(str(t or '')) for t in targets or []):
        return f"spin-off ('{m.group(0)}')"
    nz = lambda xs: {str(float(x)).rstrip('0').rstrip('.') for x in xs if re.fullmatch(r'\d+(\.\d+)?', str(x)) and float(x) < 1000}
    h_n = nz(extract_volume(h))
    base = lambda s: re.sub(r'\s+', ' ', re.sub(r'\d+', ' ', s)).strip()
    if h_n and not any(nz(extract_volume(t or '')) for t in targets or []) and base(hn) in {base(t) for t in tn}:
        has_num = any(re.fullmatch(r'\d+(\.\d+)?(\s*-\s*\d+(\.\d+)?)?', str(q or '').strip()) for _, q in abs_series or [])
        has_ser = any(n_ for n_, _ in abs_series or [])
        if not has_num and (not has_ser or h_n != {'1'}):
            return f"volume {sorted(h_n)} of a book {'whose series has no number' if has_ser else 'without series'}"
    # F428 (round 35): only the FULL targets - a clean_title head ('Percy Jackson' of 'Percy Jackson: The Lightning Thief') matched
    # Hardcover's 'Percy Jackson and the Lightning Thief' (the same book) as 'joined with another'
    for t in [t for t in dict.fromkeys(normalize_title_text(x) for x in targets or [] if x) if t]:
        if hn.startswith(t + ' ') and re.match(r'(?:and|und)\s+\w', hn[len(t) + 1:]) and len(t.split()) >= 2:
            return f"our title joined with another ('{h}')"
    return ''


def get_hardcover_data(key, targets, authors, asin, isbn, manual_url=None, use_cache=True, abs_series=(), lang=None, abs_title=None):
    """Returns (data, status) with status in 'found', 'not_found', 'blocked', 'disabled'."""
    HC_CTX['lang'] = map_language(lang) if lang else None
    HC_CTX['title'] = abs_title
    HC_CTX['kin'] = set()  # Hardcover books the F72 rule proved to be another book (the caller removes their old rating line)
    # audit 2026-11-28 (Relict Pyramid: the search asked 'The Mysteries of the Relict Pyramid Andrew Schmitt - translator'): role credits
    # are no authors for the search and the author check - the real authors only (unchanged when there are none)
    from abs_series import is_role_credit as _irc_h
    authors = [a for a in (authors or []) if not _irc_h(a)] or list(authors or [])
    if not HARDCOVER_ENABLED: return None, 'disabled'
    if HC_STATE['disabled']:
        logging.info(f"      -> ⏭️ Hardcover skipped ({HC_STATE['disabled']})")
        return None, 'blocked'
    logging.info("      -> Checking hardcover.app")
    while True:
        try:
            d = _hardcover_lookup(key, targets, authors, asin, isbn, manual_url, use_cache, abs_series)
            if d:
                logging.info(f"        ✅ Hardcover via {d['source']}: '{d.get('title')}' (Count: {d['count']}, Rating: {round(safe_float(d.get('val')), 2)}) {d['url']}")
                return d, 'found'
            return None, ('blocked' if HC_STATE['disabled'] else 'not_found')
        except SourceBlockedException as e:
            with IO_LOCK:  # parallel books: a 429 seen by several workers at once is ONE cool-down, not several
                fresh = time.monotonic() - HC_STATE.get('cool_ts', -1e9) > 60
                if fresh and HC_STATE['cooldowns'] < 2: HC_STATE['cooldowns'] += 1; HC_STATE['cool_ts'] = time.monotonic()
                go_on = not fresh or HC_STATE['cooldowns'] <= 2 and HC_STATE.get('cool_ts', 0) > time.monotonic() - 1
            if go_on and not HC_STATE['disabled']:
                wait = max(1, 60 - (time.monotonic() - HC_STATE['cool_ts']))
                logging.warning(f"        ⏸️ Hardcover per-minute limit ({e}). Waiting {wait:.0f}s ({HC_STATE['cooldowns']}/2)...")
                if wait >= 10: log_pause(abs_title, f"Hardcover per-minute limit ({e})", wait)
                time.sleep(wait); continue
            left = HC_STATE.get('daily_left')
            HC_STATE['disabled'] = f"per-minute limit (HTTP 429){f', daily requests left: {left}' if left is not None else ''}"
            logging.warning(f"        🛑 Hardcover still answers HTTP 429 = the per-MINUTE limit (60/min, shared by everything using this token), "
                            f"not the daily limit{f' ({left} requests left today)' if left is not None else ''}. Skipping Hardcover for the rest of this run.")
            return None, 'blocked'

def _hardcover_lookup(key, targets, authors, asin, isbn, manual_url, use_cache, abs_series):
    LOOKUP_HITS['hardcover'] = 0
    id_hit_ = None  # F444
    if manual_url and (m := RE_HC_SLUG.search(manual_url)):
        data = hc_query(f"query($s:String!){{ books(where:{{slug:{{_eq:$s}}}}, limit:1){{ {HC_BOOK_FIELDS} }} }}", {'s': m.group(1)})
        if books := (data or {}).get('books'): return hc_result(books[0], 'manual link')
        logging.info(f"        ⚠️ Manual Hardcover link not found: {manual_url}")
    cached = HC_CACHE.get(key) if use_cache else None
    if cached and cached.get('id'):
        book = HC_PREFETCH.get(cached['id'])
        if not book:
            data = hc_query(f"query($id:Int!){{ books(where:{{id:{{_eq:$id}}}}, limit:1){{ {HC_BOOK_FIELDS} }} }}", {'id': cached['id']})
            book = ((data or {}).get('books') or [None])[0]
        # F364 (parallel review round 17): a cached EDITION without ratings ('The Hidden Kingdom: Special Edition', 0) was kept for good -
        # such a cache entry is searched again (the main book has the ratings)
        if book and not int(book.get('ratings_count') or 0) and RE_HC_EDITION.search(str(book.get('title') or '')):
            logging.info(f"        ↪️ Cached Hardcover '{book.get('title')}' is a special edition without ratings: searching again..."); book = None
        elif book: return hc_result(book, 'cache')
        else: logging.info("        ↪️ Cached Hardcover book not found anymore, searching again...")

    # An ID hit still has to fit (ISBNs in ABS are sometimes wrong).
    conds = []
    if asin and re.fullmatch(r'[A-Z0-9]{10}', asin): conds.append({'asin': {'_eq': asin}})
    if i := normalize_isbn(isbn): conds.append({'isbn_13' if len(i) == 13 else 'isbn_10': {'_eq': i}})
    prim = authors[0] if authors else ''
    if targets and (bt_ := RE_HC_SEARCH_EDITION.sub('', str(targets[0] or '')).strip()) and bt_ != str(targets[0] or '').strip():
        targets = [bt_] + [t for t in targets if t != bt_]  # F465: searched and scored without the edition label
    queries = []
    # Title + author first; title alone finds books whose author spelling or extra contributors confuse the search
    for q in ([f"{targets[0]} {prim}", f"{clean_title(targets[0])} {prim}", targets[0]] if targets else []):
        q = q.strip()
        if q and q not in queries: queries.append(q)
    queries = queries[:3]
    eds = list(dict.fromkeys(clean_title(t) for t in targets[:3] if t and clean_title(t)))[:3]
    # One request per step, stopping at the first hit. (Measured 2026-11-05: Hardcover counts every search field of a request
    # against the minute AND daily limit, so combining steps in one request saves nothing and always pays for all steps.)
    def step(alias, q_single, vars_single, field): return hc_query(q_single, vars_single)
    if conds:
        data = step('ids', f"query($w:editions_bool_exp!){{ editions(where:$w, limit:5){{ title asin isbn_13 isbn_10 book{{ {HC_BOOK_FIELDS} }} }} }}", {'w': {'_or': conds}}, 'editions')
        best = None
        if data is None: LOOKUP_HITS['hardcover'] = None
        elif LOOKUP_HITS['hardcover'] is not None: LOOKUP_HITS['hardcover'] += len(data.get('editions') or [])
        for ed in (data or {}).get('editions') or []:
            book = ed.get('book') or {}
            ok, score, why = hc_acceptable(targets, authors, book, 0.6, abs_series, [ed.get('title')])
            via = 'ASIN' if asin and ed.get('asin') == asin else 'ISBN'
            if not ok: logging.info(f"        ✖ {via} hit '{book.get('title')}' rejected: {why}"); continue
            if not best or (book.get('ratings_count') or 0) > (best[0].get('ratings_count') or 0): best = (book, via)
        if best and (int(best[0].get('ratings_count') or 0) or not queries or not authors): return hc_result(best[0], best[1])
        if best:
            # F444 (shadow test 2026-12-03: Overlord 10 2016 -> 2023, Drizzt 19 / 25, Die Zwerge 1, Die Elfen 1): the ASIN / ISBN leads to
            # an EMPTY audiobook entry on Hardcover (0 ratings, its own late year) - the title search asks for the real book; the same book
            # by the same author WITH ratings wins (like F364), else the identifier hit stays
            id_hit_ = best
            logging.info(f"        ↪️ Hardcover {best[1]} hit '{best[0].get('title')}' has no ratings: searching the book by title too")

    kin_rejected_ = set()  # books rejected by the F72 rule: an edition title of our name does not bring them back ('Dragonsblood' edition of Dragon's Kin)
    for qi, q in enumerate(queries):
        data = step(f's{qi}', "query($q:String!){ search(query:$q, query_type:\"Book\", per_page:8, page:1){ results } }", {'q': q}, 'search')
        hits = (((data or {}).get('search') or {}).get('results') or {}).get('hits') or []
        if data is None: LOOKUP_HITS['hardcover'] = None
        elif LOOKUP_HITS['hardcover'] is not None: LOOKUP_HITS['hardcover'] += len(hits)
        cands, top_why_ = [], ''
        for h in hits:
            doc = h.get('document') or {}
            try: doc['id'] = int(doc.get('id'))
            except (TypeError, ValueError): continue
            ok, score, why = hc_acceptable(targets, authors, doc, 0.85, abs_series, pure=True)
            if ok and hc_part_of_ours(targets, doc):  # 'Night Journey' = 'The Green Mile, Part 5 : Night Journey' for our 'The Green Mile'
                ok, why = False, 'a part of our book (alternative title)'
            if ok: cands.append((score, doc))
            else:
                logging.debug(f"        ✖ HC '{doc.get('title')}' rejected: {why}")
                if h is hits[0]: top_why_ = f"; top hit '{doc.get('title')}' rejected: {why}"  # F465: in the INFO line below
        if cands:
            # a hit whose MAIN title fits beats hits that fit only via an alternative title (Hardcover lists 'Queen Takes Rose' as an
            # alternative title of the other book 'Queen'); translations are unaffected (there is no main-title hit then)
            main_fit = [(s_, d) for s_, d in cands if hc_title_score(targets, {**d, 'alternative_titles': []}, (), True) >= 0.85]
            if main_fit and len(main_fit) < len(cands): cands = main_fit
            kin_docs_ = [h.get('document') or {} for h in hits] if not main_fit else []
            if not main_fit and targets and (tq_ := str(targets[0] or '').strip()) and tq_ != q and not hc_exact_title_kin(targets, authors, kin_docs_, {d.get('id') for _, d in cands}):
                # the title alone once more: the author query may hide the other person's book ('Dragonsblood Anne McCaffrey' -> only Dragon's Kin)
                d2_ = step('kin', "query($q:String!){ search(query:$q, query_type:\"Book\", per_page:8, page:1){ results } }", {'q': tq_}, 'search')
                for h2_ in (((d2_ or {}).get('search') or {}).get('results') or {}).get('hits') or []:
                    dd_ = h2_.get('document') or {}
                    try: dd_['id'] = int(dd_.get('id'))
                    except (TypeError, ValueError): continue
                    kin_docs_.append(dd_)
            if not main_fit and (twin := hc_exact_title_kin(targets, authors, kin_docs_, {d.get('id') for _, d in cands})):
                # loop 2026-11-30 (F72): our title is only an ALTERNATIVE title of the hit ('Dragon's Kin' lists 'Dragonsblood'), while
                # Hardcover has a book of exactly our title by an author of the same family name (Todd McCaffrey) - the hit is another book
                logging.info(f"        ✖ HC '{cands[0][1].get('title')}' rejected: our title is only its alternative title, and '{twin}' is a Hardcover book of exactly our title")
                kin_rejected_ |= {d.get('id') for _, d in cands}; HC_CTX['kin'] = set(HC_CTX.get('kin') or ()) | kin_rejected_; cands = []
        if cands:
            top = max(s for s, _ in cands)
            # Several near-equal titles (duplicates on Hardcover): take the one with the most ratings
            score, doc = max((c for c in cands if c[0] >= top - 0.05), key=lambda c: (c[1].get('ratings_count') or 0, c[0]))
            if id_hit_ and (doc.get('id') == id_hit_[0].get('id') or not int(doc.get('ratings_count') or 0)):
                logging.info(f"        🔍 Hardcover search '{q}': no rated book beside the {id_hit_[1]} hit - it stays")  # F444
                return hc_result(id_hit_[0], id_hit_[1])
            logging.info(f"        🔍 Hardcover search '{q}': '{doc.get('title')}' accepted (score {score:.2f}, {len(hits)} hits)"
                         + (f" instead of the empty {id_hit_[1]} entry '{id_hit_[0].get('title')}'" if id_hit_ else ''))
            if 'editions' in HC_BOOK_FIELDS and not doc.get('editions'):
                # import check 2026-12-01 (F123, 'The Invisible Library': year 2021 -> 2005): a search hit is the search index's document -
                # no editions, so every edition check of the year (majority, plausibility) saw nothing and Hardcover's wrong 2005 was taken
                # (15 of 21 editions say 2014). One request adds the book's year + editions
                # F357 (parallel review round 13): the same request brings the genre votes (cached_tags; search hits had none: no genre fill for
                # books not on Audible) - and a failed request means NO year from this hit (F68: no answer = no change)
                ed_ = hc_query("query($id:Int!){ books(where:{id:{_eq:$id}}, limit:1){ release_year cached_tags " + HC_EDITIONS_Q + " } }", {'id': doc['id']})  # F446
                b_ = ((ed_ or {}).get('books') or [None])[0]
                if b_: doc = dict(doc, editions=b_.get('editions') or [], release_year=b_.get('release_year') or doc.get('release_year'), cached_tags=b_.get('cached_tags') or doc.get('cached_tags'))
                else: doc = dict(doc, release_year=None)
            return hc_result(doc, 'search')
        logging.info(f"        🔍 Hardcover search '{q}': no matching hit ({len(hits)} hits){top_why_}")
    if id_hit_: return hc_result(id_hit_[0], id_hit_[1])  # F444: nothing better found
    if eds:
        data = step('ted', f"query($t:[String!]){{ editions(where:{{title:{{_in:$t}}}}, limit:10){{ title book{{ {HC_BOOK_FIELDS} }} }} }}", {'t': eds}, 'editions')
        if data is None: LOOKUP_HITS['hardcover'] = None
        elif LOOKUP_HITS['hardcover'] is not None: LOOKUP_HITS['hardcover'] += len(data.get('editions') or [])
        best = None
        for ed in (data or {}).get('editions') or []:
            book = ed.get('book') or {}
            if not book.get('id') or book.get('id') in kin_rejected_: continue
            ok, score, why = hc_acceptable(targets, authors, book, 0.85, abs_series, [ed.get('title')], pure=True)
            if not ok: logging.debug(f"        ✖ HC edition '{ed.get('title')}' -> '{book.get('title')}' rejected: {why}"); continue
            if not best or (book.get('ratings_count') or 0) > (best[0].get('ratings_count') or 0): best = (book, ed.get('title'))
        if best:
            d = hc_result(best[0], 'edition title')
            d['alts'] = list(dict.fromkeys([*d['alts'], best[1]]))  # the edition title IS a title of this book (cross-check)
            logging.info(f"        🔍 Hardcover edition '{best[1]}' -> book '{best[0].get('title')}' accepted")
            return d
    return None

def hc_audio_asin(hc, abs_dur, authors, targets, narrators, lang):
    """Second-source path: Hardcover lists the Audible ASIN (+ audio length) of the audio edition. A candidate is taken only if the
    Audible product itself confirms author, runtime (+-10 min) and title, and the narrator does not contradict.
    Returns (asin, evidence, product) or None."""
    if not (hc and hc.get('id') and abs_dur): return None
    data = hc_query("query($id:Int!){ editions(where:{book_id:{_eq:$id}, asin:{_is_null:false}, audio_seconds:{_gt:0}}, limit:10){ asin title audio_seconds } }",
                    {'id': hc['id']})
    cands = [e for e in ((data or {}).get('editions') or []) if e.get('asin') and abs(abs_dur - (e.get('audio_seconds') or 0)) <= 600]
    for e in cands[:3]:
        asin = e['asin']
        if ASIN_OWNERS.get(asin): continue
        p = get_audible_data(asin, lang)
        if not p or not p.get('title_raw'): continue
        auth_ok = match_author(authors, ', '.join(p.get('authors_raw') or []))
        dur_ok = bool(p.get('runtime_sec') and abs(abs_dur - p['runtime_sec']) <= 600)
        t_abs = max([search_match_score(t, p['title_raw'], p.get('subtitle_raw')) for t in targets] or [0])
        t_hc = search_match_score(hc.get('title') or '', p['title_raw'], p.get('subtitle_raw'))
        hc_solid = hc.get('source') in ('ISBN', 'ASIN', 'manual link')
        a_narr, c_narr = narr_keys(narrators), narr_keys(p.get('narrators_raw'))
        narr_contra = bool(a_narr and c_narr and not a_narr & c_narr)
        # false-positive test 2026-11-16: without a narrator in ABS nothing confirms the recording but the runtime - +-2 min like the
        # Audible search ('Caliban's War' on a file of another volume, 6 min off, was taken here while the search rejected it)
        if not a_narr and dur_ok and abs(abs_dur - p['runtime_sec']) > 120: dur_ok = False
        logging.info(f"        🔗 Hardcover edition ASIN {asin} ('{p['title_raw']}'): author {'✓' if auth_ok else '✗'}, runtime {'✓' if dur_ok else '✗'}, "
                     f"title vs ABS {t_abs:.2f}, vs Hardcover {t_hc:.2f}{' (ISBN-confirmed)' if hc_solid else ''}{', narrator differs' if narr_contra else ''}")
        if auth_ok and dur_ok and not narr_contra and (t_abs >= 0.85 or (hc_solid and t_hc >= 0.85)):
            return asin, ['hardcover-edition-asin', 'author', 'runtime', 'title' if t_abs >= 0.85 else 'title-via-hardcover-isbn'], p
    return None

def hc_replacement_isbn(hc, asin, abs_dur, abs_lang="English"):
    """ISBN-13 of a PRINT edition of the (verified) Hardcover book, in the SAME language as the book (user decision 2026-11-04: the ISBN
    field holds the normal book's ISBN; the audiobook is identified by its ASIN). Audio editions (with an ASIN or an audio length) are
    skipped; no Polish ISBN for an English audiobook. Returns (isbn, how) or None.
    F442 (shadow test 2026-12-03, 41 books without a print ISBN although Hardcover lists one): 25 editions in Hardcover's own order, the
    language-less ones dropped and a print edition whose 'asin' is its ISBN-10 (Amazon lists print books so) taken for audio. Now (live
    query; recordings keep the old one): only non-audio editions, the most read first (users_count); an ISBN-10 'asin' that is neither
    this book's nor another library book's ASIN counts as print; second stage: an edition WITHOUT a language whose ISBN group fits the
    book language (978-0/1, 979-8 English; 978-3 German)."""
    if recorder.RECORD_DIR or recorder.REPLAY_DIR:
        q_ = "query($id:Int!){ editions(where:{book_id:{_eq:$id}, isbn_13:{_is_null:false}}, limit:25){ isbn_13 asin audio_seconds language{ language } } }"
    else:
        q_ = ("query($id:Int!){ editions(where:{book_id:{_eq:$id}, isbn_13:{_is_null:false}, _or:[{audio_seconds:{_is_null:true}}, {audio_seconds:{_eq:0}}]}, "
              "order_by:{users_count:desc_nulls_last}, limit:40){ isbn_13 asin audio_seconds users_count reading_format_id language{ language } } }")
    data = hc_query(q_, {'id': hc['id']})
    if data is None:  # F490 (round 45): query failed (429 / timeout / 5xx) - not 'no print edition': no audio-ISBN fallback in this run
        HC_ISBN_FAILED.add(str(asin or '').strip().upper()); return None
    own_ = str(asin or '').strip().upper()

    def print_(e):
        a_ = str(e.get('asin') or '').strip().upper()
        if e.get('audio_seconds'): return False
        if e.get('reading_format_id') in (2, 4): return False  # F442 review: Hardcover's format 2 = audiobook, 4 = ebook (1 = physical)
        return not a_ or bool(re.fullmatch(r'\d{9}[\dX]', a_) and a_ != own_ and not ASIN_OWNERS.get(a_))
    eds = [(normalize_isbn(e.get('isbn_13')), e) for e in ((data or {}).get('editions') or []) if isinstance(e, dict)]
    eds = [(i, e) for i, e in eds if i and isbn_checksum_ok(i) and print_(e)]
    eds.sort(key=lambda x: (bool(x[1].get('asin')), -int(x[1].get('users_count') or 0)))  # an edition without any ASIN first (surely print)
    lang_ = lambda e: str(((e.get('language') or {}).get('language')) or '').strip().lower()
    same_lang = [(i, e) for i, e in eds if lang_(e) == str(abs_lang or '').lower()
                 and isbn_group_fits(i, abs_lang)]  # Hardcover's edition language is sometimes wrong (a Russian 978-5 'English' edition)
    if same_lang: return same_lang[0][0], 'print edition of the same book (same language)'
    no_lang = [(i, e) for i, e in eds if not lang_(e) and ISBN_GROUPS.get(str(abs_lang or '').lower()) and isbn_group_fits(i, abs_lang)]
    return (no_lang[0][0], 'print edition of the same book (no language on Hardcover, ISBN group fits)') if no_lang else None

ISBN_GROUPS = {'english': ('9780', '9781', '9798'), 'german': ('9783',), 'french': ('9782',), 'spanish': ('97884',), 'italian': ('97888',),
               'dutch': ('97890', '97894'), 'japanese': ('9784',)}

def isbn_group_fits(isbn13, lang):
    """The ISBN registration group must belong to the book language (978-0/1 and 979-8 English, 978-3 German, ...); unknown language: no check."""
    groups = ISBN_GROUPS.get(str(lang or '').lower())
    return not groups or str(isbn13 or '').startswith(groups)

def fold_accents_s(t):
    return ''.join(c for c in unicodedata.normalize('NFKD', (t or '').translate(_FOLD_EXTRA)) if not unicodedata.combining(c))  # F208

def _plain_text(html_text):
    t = re.sub(r'<[^>]+>', ' ', html_lib.unescape(html_text or ''))
    return re.sub(r'\s+', ' ', t).strip()

def _sum_norm(t):
    return re.sub(r'[^a-z0-9]+', ' ', re.sub(r'<[^>]+>', ' ', html_lib.unescape(t or '')).lower()).strip()

_LANG_WORDS = {  # frequent short words per language (description check 2026-11-16: French text on 'Malice', Spanish on 'Dreams of Steel')
    'English': ('the', 'and', 'of', 'is', 'his', 'her', 'with', 'to', 'that', 'he', 'she', 'from'),
    'German': ('der', 'die', 'und', 'das', 'ist', 'nicht', 'ein', 'eine', 'mit', 'sich', 'auf', 'dem', 'den', 'von'),
    'French': ('les', 'des', 'est', 'une', 'dans', 'qui', 'que', 'pour', 'sur', 'avec', 'il', 'elle', 'aux', 'du', 'ont'),
    'Spanish': ('el', 'los', 'las', 'una', 'que', 'por', 'con', 'para', 'del', 'como', 'había', 'pero', 'su', 'se'),
    'Italian': ('il', 'gli', 'della', 'che', 'una', 'per', 'con', 'non', 'sono', 'nel', 'alla', 'questo'),
    'Dutch': ('het', 'een', 'van', 'en', 'de', 'niet', 'zijn', 'met', 'voor', 'dat', 'hij', 'zij'),
    'Portuguese': ('os', 'uma', 'que', 'não', 'com', 'para', 'por', 'dos', 'das', 'ele', 'ela', 'seu'),
}

def text_language(t):
    """The language a text is clearly written in (by its short function words), or None when unclear / too short."""
    ws = re.findall(r"[a-zäöüßàâçéèêëîïôûùüÿñáíóú]+", _plain_text(t).lower())
    if len(ws) < 8: return None
    sc = sorted(((sum(w in v for w in ws), k) for k, v in _LANG_WORDS.items()), reverse=True)
    (n1, l1), (n2, _) = sc[0], sc[1]
    return l1 if n1 >= 3 and n1 >= 3 * max(n2, 0.67) else None

def desc_language_wrong(own, audible, book_lang):
    """The ABS text is clearly in another language than the book (English text on a German book, French / Spanish text on an English
    book) while Audible's summary is in the book's language."""
    # check 2026-11-15: short texts too ('Book 1 of [Fellowship of the Ring](openlibrary...)' on Die Gefährten) and Audible's short
    # merchandising summary (Huckleberry Finn) - the language must still be clear on both sides
    l = str(map_language(book_lang) or '')
    if l not in _LANG_WORDS: return False
    a, b = text_language(own), text_language(audible)
    return bool(a and a != l and b == l)

DESC_MIN_LEN = int(os.getenv('DESC_MIN_LEN', 200))  # user 2026-11-16: Audible's / Hardcover's text is used from this length on

def hc_description_ok(hc, title, book_lang, authors=None):
    """Hardcover's description as fallback: only for a sure match (ASIN / ISBN / manual link or a close title), at least DESC_MIN_LEN
    characters and clearly in the book's language (Hardcover's texts are mostly English: German books rarely get one)."""
    d = str((hc or {}).get('description') or '').strip()
    if not d or len(d) < DESC_MIN_LEN or text_language(d) != book_lang: return ''
    if not hc_sure_match(hc, title, authors): return ''
    if description_is_reviews(d) or description_junk(d): return ''
    return '<p>' + '</p><p>'.join(html_lib.escape(x.strip()) for x in re.split(r'\n\s*\n', d) if x.strip()).replace('\n', '<br>') + '</p>'

HC_GENRE_TOP = int(os.getenv('HC_GENRE_TOP', 10))  # Hardcover genres only for books whose top genre has this many votes
HC_GENRE_MIN = int(os.getenv('HC_GENRE_MIN', 5))   # ... and only genres with at least this many votes

def hc_voted_genres(votes):
    """Hardcover's reader-voted genres that count (user 2026-11-16: only when the source is good - well-known books with many votes):
    the book's top genre has >= HC_GENRE_TOP votes, the genre itself >= HC_GENRE_MIN votes and >= 30 % of the top's. The user's own genre
    rules (GENRE_RULES) apply like to Audible's names. (Median over the library: ONE genre with 2+ votes - most books get nothing.)"""
    votes = [(str(t or '').strip(), int(c or 0)) for t, c in (votes or [])]
    top = max([c for _, c in votes] or [0])
    if top < HC_GENRE_TOP: return []
    out = [apply_genre_rules(t) for t, c in votes if c >= HC_GENRE_MIN and c >= 0.3 * top and re.fullmatch(r"[A-Za-z][A-Za-z '&-]{1,40}", t)]
    return [t for t in out if t]

def hc_fill_genres(cur, votes, gmax, lang=None, known=None, ladders=None):
    """User 2026-11-16: fewer than gmax genres after Audible -> filled up with Hardcover's voted genres, cleaned like Audible's (one name
    per genre, no umbrella categories, themes are no genres, no duplicate in another spelling, 'Epic' not next to 'Epic Fantasy')."""
    from abs_series import canonical_genre as _cg, genre_key as _gk, MAIN_GENRES as _MAIN, _FOREIGN_GENRE, GENERIC_GENRES, audience_unnamed as _aun
    cur = [g for g in cur or [] if isinstance(g, str)]
    if len(cur) >= gmax: return []
    aud_x_ = _aun(ladders)  # F626 (user 2026-12-08): no audience genre the book's Audible ladders do not name
    have, add = {_gk(x) for x in cur}, []
    # dry run 2026-11-16: readers' votes scatter ('Science Fiction' on Knife of Dreams, 'Fantasy' on Exit Strategy): at most ONE main genre
    # from Hardcover - its top-voted one - and only when the book has none; 'Graphic Novel' counts the comic edition, not the audiobook
    main_ok = not any(_gk(x) in _MAIN for x in cur)
    for t in hc_voted_genres(votes):
        if lang == 'English' and _FOREIGN_GENRE.search(t): continue  # 'Action & Abenteuer' on an English book (like the genre cleanup)
        g = _cg(t)
        if not g or _gk(g) in have or (_gk(g) == 'epic' and 'epicfantasy' in have) or _gk(g) == 'graphicnovel': continue
        if _gk(g) in aud_x_ or _gk(t) == 'roleplayinggames': continue  # F626: readers' 'Role Playing Games' is no LitRPG evidence (F420)
        if _gk(g) in GENERIC_GENRES or (_gk(g) == 'manga' and 'lightnovel' in have): continue  # 2026-11-16: never a generic genre
        if known is not None and _gk(g) not in known: continue  # only genre names the library / Audible know ('Imaginary wars and battles', 'General': no)
        if _gk(g) in _MAIN:
            if not main_ok: continue
            main_ok = False
        have.add(_gk(g)); add.append(g)
    return add[:gmax - len(cur)]

def hc_main_genre_fix(cur, votes, dropped=()):
    """F464 (shadow test 2026-12-03 P6, Steelheart ['Romance'], Outcast of Redwall ['Contemporary Fiction']): Audible gave a new book ONE
    genre, neither Fantasy nor Science Fiction (nor one of their sub-genres), Hardcover's readers do not vote it at all but vote Fantasy /
    Science Fiction (>= 3, more than the other) -> Hardcover's main genre in its place; an audience genre (Young Adult, Children's) stays
    beside it. None = no change."""
    from abs_series import canonical_genre as _cg, genre_key as _gk, AUDIENCE_GENRES as _AUD
    cur = [g for g in cur or [] if isinstance(g, str) and g.strip()]
    if len(cur) != 1 or 'fantasy' in _gk(cur[0]) or 'sciencefiction' in _gk(cur[0]) or _gk(cur[0]) in ('scifi', 'litrpg', 'spaceopera'): return None
    gv, oth = {'Fantasy': 0, 'Science Fiction': 0}, {}
    for t, c in votes or []:
        g = _cg(str(t or '')) or str(t or '')
        try: c = int(c or 0)
        except (TypeError, ValueError): continue
        if g in gv: gv[g] = max(gv[g], c)
        else: oth[_gk(g)] = max(oth.get(_gk(g), 0), c)
    top = max(gv, key=gv.get)
    if gv[top] < 3 or gv[top] <= min(gv.values()) or _gk(top) in set(dropped or ()) or oth.get(_gk(cur[0]), 0) >= 1: return None
    return [top] + (cur if _gk(cur[0]) in _AUD else [])

def hc_fill_theme_tags(cur_tags, votes, limit=6):
    """User 2026-11-16: fewer than 6 tags (rating tags and lock_* do not count) -> themes from Hardcover's voted genres ('Dragons'); its
    'Tag' / 'Mood' categories are reader opinions ('Weak Character Development', 'dark') and are not used."""
    from abs_series import tag_theme as _tt  # F425: not 'Magic'
    cur = [t for t in cur_tags or [] if isinstance(t, str)]
    real = [t for t in cur if not t.startswith('lock_') and not re.match(r'(?i)^(audible|hardcover)\s+\d', t)]
    if len(real) >= limit: return []
    low = {t.lower() for t in cur}
    return [x for x in dict.fromkeys(_tt(t) for t in hc_voted_genres(votes)) if x and x.lower() not in low][:limit - len(real)]

def known_genre_keys():
    """Genre names the script knows: every genre that came from Audible (AUD_GENRES, all runs) and the names of the synonym table."""
    from abs_series import genre_key as _gk, _GENRE_SYN_KEYS
    with IO_LOCK: return {_gk(g) for g in AUD_GENRES} | set(_GENRE_SYN_KEYS)

def hc_sure_match(hc, title, authors=None):
    """The Hardcover book is surely this book: matched by ASIN / ISBN / manual link, or a close title (a title search can land on another
    book listing this title as an alternative - 2026-11-15 year check)."""
    if not hc: return False
    if hc.get('source') == 'manual link' or hc.get('_cc_ok'): return True
    # F357 (parallel review round 13): an ASIN / ISBN link alone at a title score of 0.6 ('The Fellowship of the Ring' with the ASIN of
    # 'The Return of the King' got book 3's series, description, genres) - the title must fit too
    if hc.get('source') in ('ASIN', 'ISBN'): return title_similarity(title, hc.get('title') or '') >= 0.85
    # new-books test 2026-11-16: a title-only hit without any ABS author ('piranesi') is no proof - Hardcover's description / series /
    # genres only with a matching author
    return title_similarity(title, hc.get('title') or '') >= 0.85 and bool(authors) and match_author(authors, ', '.join(hc.get('authors') or []))

def hc_isbn_sure(hc, title, authors, book_lang):
    """F441: a Hardcover book surely this book (hc_sure_match; not tied by the ABS ISBN itself) and the book language known (English /
    German): its print ISBN may fill / repair the ISBN without an Audible ASIN."""
    return bool(hc and hc.get('id') and hc.get('source') != 'ISBN' and book_lang in ('English', 'German') and hc_sure_match(hc, title, authors))

def hc_title_tail(hc_title, title, series=None, lang=None):
    """F416 (shadow test 2026-12-03): Hardcover's title = the book's title + ': ' + a subtitle ('Babel: Or the Necessity of Violence ...',
    'Konosuba ... (Light Novel), Vol. 12: <volume title>') -> that subtitle. None when it is a label of the book's own series, a series /
    marketing tail ('A LitRPG Adventure', F170 / F307), a kind-of-book line ('A Novel'), a series label of any series, names another
    volume, is in another language, a format label or the series name itself."""
    if not hc_title or not title: return None
    nt, tail = normalize_title_text(title), None
    for m in re.finditer(r'\s*:\s+', hc_title):
        if nt and normalize_title_text(hc_title[:m.start()]) == nt:
            tail = hc_title[m.end():].strip(); break
    if not tail or len(tail) < 3 or len(tail) > 120 or not re.search(r'[^\W\d_]', tail): return None
    from abs_series import clean_series_label_subtitle as _csl_, marketing_subtitle as _mks_, foreign_for_book as _ffb_
    if _csl_(tail, series or [], lang) != tail or _mks_(tail) or RE_GENERIC_SUBTITLE.fullmatch(tail) or RE_SERIES_LABEL_SUB.fullmatch(tail): return None
    if re.search(r'(?i)\b(?:light novel|unabridged|ungek(?:ü|ue)rzt|audiobook|h(?:ö|oe)rbuch|edition)\b', tail) or _ffb_(tail, lang): return None
    if re.match(r'(?i)^an?\s', tail) and re.search(r'(?i)\b(?:litrpg|gamelit|progression|cultivation|xianxia|wuxia|isekai|dungeon[- ]core)\b', tail): return None  # genre tagline
    if normalize_title_text(tail) in {normalize_title_text(x.get('name') or '') for x in series or []}: return None
    own = set()
    for x in series or []:
        try: own.add(float(str(x.get('sequence')).strip()))
        except (TypeError, ValueError): pass
    t_v = {float(q) for q in re.findall(r'(?i)(?:\b(?:book|vol\.?|volume|band|teil|part)|#)\s*(\d+(?:\.\d+)?)\b', tail)}
    if t_v and not t_v & own: return None
    return tail

def description_junk(own):
    """The ABS text is no description at all (user 2026-11-16: 'complete nonsense' is emptied when no source has a text): only reader
    reviews, only links ('Book 1 of [Fellowship of the Ring](https://openlibrary...)'), only a credit ('MacLeod Andrews (Narrator)')."""
    t = _plain_text(own)
    if not t: return None
    if description_is_reviews(t): return 'only reader reviews'
    rest = re.sub(r'\[([^\]]*)\]\(https?://[^)]*\)', r'\1', t)
    if re.search(r'https?://|www\.', t) and len(re.sub(r'https?://\S+|www\.\S+', '', t).strip()) < 40: return 'only a link'
    if rest != t and len(rest) < 120 and re.match(r'(?i)^(book|volume|part)\s+\d+\s+of\b', rest): return 'only a series link'
    if re.fullmatch(r"(?i)[\w .,'’-]{2,60}\((?:narrator|author|translator|reader)\)", t): return 'only a credit'
    # F625 (description loop round 1, 2026-12-08): a leftover internal note / a bare reading credit is no description ('Read by Robbie
    # McNab (1999) - not the Audible edition; wanted B01IRUA5VI John Lee stays searched' on The Naked God) - short texts only
    if len(t) < DESC_MIN_LEN:
        if re.fullmatch(rf"(?:(?i:read|narrated|performed)\s+by|(?i:gelesen|gesprochen)\s+von)\s+{_CREDIT_NAMES}(?:\s*\(\d{{4}}\))?\.?", t):
            return 'only a reading credit'
        if sum(bool(re.search(p_, t)) for p_ in _NOTE_SIGNS) >= 2: return 'only an internal note'
    return None

_CREDIT_NAME = r"[A-ZÄÖÜ][\w'’.-]*(?:\s+(?:[A-ZÄÖÜ][\w'’.-]*|de|van|von|der|la|le|du)){0,4}"
_CREDIT_NAMES = rf"{_CREDIT_NAME}(?:\s*(?:,|&|\band\b|\bund\b)\s*{_CREDIT_NAME}){{0,3}}"
_NOTE_SIGNS = (r'(?i)^(?:read|narrated|performed)\s+by\b|^(?:gelesen|gesprochen)\s+von\b', r'(?i)\bnot\s+the\s+audible\s+(?:edition|recording|version)\b',
               r'\bB0[0-9A-Z]{8}\b', r'(?i)\bwanted\b', r'(?i)\bstays?\s+searched\b')
_STUB_NUM = (r'(?:\d+|one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|thirteen|fourteen|fifteen|sixteen|seventeen|'
             r'eighteen|nineteen|twenty)')
_STUB_ORD = r'(?:first|second|third|fourth|fifth|sixth|seventh|eighth|ninth|tenth|eleventh|twelfth|\d+(?:st|nd|rd|th))'


def description_stub(own):
    """F625: a publisher stub that only says which volume this is ('Kirill Klevanski presents book seven in the Dragon Heart series...',
    'S. M. Gaither presents Book 5 in the Shadows and Crowns series...', 'The fifth book in the X saga.') - under DESC_MIN_LEN characters.
    A real summary may replace it; without one it stays (it is no junk)."""
    t = _plain_text(own)
    if not t or len(t) >= DESC_MIN_LEN: return False
    return bool(re.fullmatch(rf"(?i)(?:.{{2,80}}?\s+presents\s+)?(?:the\s+)?(?:{_STUB_ORD}\s+(?:book|volume|installment|novel|instalment)|"
                             rf"(?:book|volume|vol\.?|part|novel)\s+(?:#\s*)?{_STUB_NUM})\s+(?:in|of)\s+(?:the\s+)?.{{1,80}}?\s+"
                             rf"(?:series|saga|trilogy|cycle|chronicles?|sequence)\s*(?:\.{{1,3}}|…|!)?", t))

def description_is_reviews(own):
    """The ABS text is only reader reviews / praise, no description ('Review "The way this story evolved ..." - 5 stars. Richard White'
    on Portal to Nova Roma 3, 2026-11-16)."""
    t = _plain_text(own)
    if not (re.match(r'(?i)^(?:editorial\s+)?(?:reviews?|praise(?:\s+for\b[^"“]{0,80})?)\s*:?\s*["“]', t)
            and len(re.findall(r'(?i)\b\d\s*stars?\b|["“][^"”]{20,}["”]\s*[-–—]', t)) >= 1): return False
    # audit 2026-11-28 ('Death's End', 'The Dark Forest': Audible's own summary opens with 'PRAISE FOR THE THREE-BODY PROBLEM SERIES: "..."
    # - The New York Times' and then tells the plot): praise FIRST is no review-only text - what is left without the quotes and their
    # sources must be short
    rest = re.sub(r'["“][^"”]{10,}["”]\s*(?:[-–—]\s*[^"“.]{0,80}?(?=\s+["“]|\s*$|\.\s)|)', ' ', t)
    rest = re.sub(r'(?i)^(?:editorial\s+)?(?:reviews?|praise(?:\s+for\b[^:"“]{0,80})?)\s*:?', ' ', rest)
    return len(re.sub(r'\s+', ' ', rest).strip()) < 300

_SUM_HEAD = {}

def summary_of_other_asin(asin):
    """F89: Audible's summary of this ASIN is (nearly) the summary of ANOTHER library ASIN (Audible's copy-paste) -> that book's title, else
    None. Indexed by the summary's first 200 normalized characters, then checked with difflib."""
    mine = (SUMMARY_INDEX.get(asin) or [None, ''])[1]
    if not mine or len(mine) < 120: return None
    with IO_LOCK:
        if _SUM_HEAD.get('_') != len(SUMMARY_INDEX):  # F352: rebuilt when the index grew (new imports of this run were never indexed)
            _SUM_HEAD.clear(); _SUM_HEAD['_'] = len(SUMMARY_INDEX)
            for a2, (t2, s2) in list(SUMMARY_INDEX.items()):
                if s2: _SUM_HEAD.setdefault(s2[:200], []).append((a2, t2, s2))
        cands_ = list(_SUM_HEAD.get(mine[:200], []))  # F353: read under the lock (another thread may rebuild it)
    # F356 (parallel review round 13): only ANOTHER LIBRARY book with another title - editions of the same book share the publisher text
    # (F353 indexed other editions too: 168 library books 'kept' their text because of 'Chapterhouse Dune' = 'Chapterhouse Dune')
    lib_ = {r_.get('asin') for r_ in list(RESULTS.values()) if isinstance(r_, dict) and r_.get('asin')}
    my_t = normalize_title_text((SUMMARY_INDEX.get(asin) or [''])[0])
    for a2, t2, s2 in cands_:
        if a2 != asin and a2 in lib_ and normalize_title_text(t2 or '') != my_t and difflib.SequenceMatcher(None, mine[:400], s2[:400]).ratio() >= 0.9: return t2
    return None

_SUM_SH = {}  # I15: asin -> (summary text, its 6-word phrase set)

def description_of_other_book(own, asin, title):
    """The ABS description (without our block) is Audible's summary of ANOTHER book (round 3, 2026-11-09: 86 Vol. 4 had Vol. 5's text,
    Tom Sawyer had Iron Gold's): it differs from this book's own summary, matches another product's (>= 0.75, 6-word phrases shared)
    and does not name this book's title (a publisher template like 'The audiobook of The Light Fantastic is read by...' does).
    Returns that book's title or None."""
    n = _sum_norm(own)
    if len(n) < 120 or not asin: return None
    mine = (SUMMARY_INDEX.get(asin) or [None, ''])[1]
    if mine and difflib.SequenceMatcher(None, n[:400], mine[:400]).ratio() >= 0.3: return None
    nt = normalize_title_text(re.split(r'\s*[:(]', title or '')[0])
    sh = set(zip(*[n[:800].split()[i:] for i in range(6)]))
    best = None
    for a2, (t2, s2) in list(SUMMARY_INDEX.items()):
        if a2 == asin or not s2: continue
        # improvement 2026-12-02 (I15): the 6-word phrase sets of all ~5,000 summaries were rebuilt on every call (146 ms) - cached per text
        c_ = _SUM_SH.get(a2)
        if c_ is None or c_[0] is not s2: c_ = _SUM_SH[a2] = (s2, set(zip(*[s2[:800].split()[i:] for i in range(6)])))
        if len(sh & c_[1]) < 4: continue
        r = difflib.SequenceMatcher(None, n[:400], s2[:400]).ratio()
        own_named = len(nt) >= 6 and f' {nt} ' in f' {n} ' and f' {nt} ' not in f' {normalize_title_text(t2)} '  # 'The audiobook of The Light Fantastic...'
        if r >= 0.75 and not own_named and (not mine or difflib.SequenceMatcher(None, mine[:400], s2[:400]).ratio() < 0.5) and (best is None or r > best[0]): best = (r, t2)
    return best[1] if best else None

def description_replaceable(own, audible):
    """Is the ABS description (without our rating block) provably not the user's own text, so Audible's complete summary may
    replace it? (a) it is a truncated beginning of Audible's text, or (b) very short (< 30 % of Audible's and < 300 characters).
    Returns the reason or None. A long own text is never replaced."""
    a, b = _plain_text(own), _plain_text(audible)
    if not a or not b or len(b) <= len(a): return None
    core_a = re.sub(r'(\.\.\.|…|\[more\]|read more)$', '', a, flags=re.I).strip()
    if len(core_a) >= 40 and b.lower().startswith(core_a.lower()[:max(40, len(core_a) - 3)]): return f"ABS text is a truncated beginning ({len(a)} of {len(b)} characters)"
    if len(a) < 300 and len(a) < 0.3 * len(b): return f"ABS text very short ({len(a)} vs {len(b)} characters)"
    return None

def normalize_desc(d):
    """Compare descriptions independent of how ABS stores them ('<br />' vs '<br>', '&amp;' vs '&'). F637: a link counts by its href
    only (ABS's sanitizer may drop / reorder the other attributes - otherwise every run would write the block again)."""
    d = html_lib.unescape(d or '')
    d = RE_A_OPEN.sub(lambda m_: f'<a href="{m_.group(2)}">' if m_.group(2) is not None else '<a>', d)
    return re.sub(r'\s+', ' ', re.sub(r'<br\s*/?>', '<br>', d)).strip()

def strip_rating_block(desc):
    """Description text without our rating block (used to detect 'empty' descriptions)."""
    d = RE_RATING_BLOCK.sub('', desc or '')
    return re.sub(r'(?:\s|<br\s*/?>|<p>\s*</p>)+', ' ', d, flags=re.I).strip()

def parse_rating_block(desc):
    """Split our rating block into {source: 'Audible (n):<br>line<br>line'} (used to keep old values)."""
    block = (RE_RATING_BLOCK.search(desc or '') or [''])[0]
    out, cur = {}, None
    for line in re.split(r'<br\s*/?>', block):
        line = line.strip()
        if line.startswith(('⭐', '─')): cur = None; continue
        if m := RE_BLOCK_HEAD.match(line): cur = m.group(1); out[cur] = [line]
        elif cur and line: out[cur].append(line)
    return {k: '<br>'.join(v) for k, v in out.items()}

def rating_url(src, d):
    """F637: the page of the rating actually shown - Audible: https://<store>/pd/<ASIN> of the product whose ratings are used ('ratings_from':
    the released edition, F262 Hanging Tree), '?ipRedirectOverride=true' on every store but .de (audible.com sends German visitors to
    .de otherwise); Goodreads: the book page found ('url', query dropped); Hardcover: hardcover.app/books/<slug>. None when unknown."""
    if not isinstance(d, dict): return None
    if src == 'Audible':
        asin = str(d.get('ratings_from') or d.get('asin') or '').strip()
        dom = str((d.get('ratings_domain') if d.get('ratings_from') else None) or d.get('domain') or '').strip().lower()
        if not re.fullmatch(r'[A-Z0-9]{10}', asin) or not re.fullmatch(r'www\.audible\.[a-z]{2,3}(?:\.[a-z]{2})?', dom): return None
        return f"https://{dom}/pd/{asin}" + ('' if dom == 'www.audible.de' else '?ipRedirectOverride=true')
    if src == 'Goodreads':
        u = re.split(r'[?#]', str(d.get('url') or '').strip())[0]
        return u if re.fullmatch(r'https://www\.goodreads\.com/book/show/\d+[\w.\-]*', u) else None
    if src == 'Hardcover':
        sl = str(d.get('slug') or '').strip()
        return f"https://hardcover.app/books/{sl}" if re.fullmatch(r'[a-z0-9][a-z0-9\-]*', sl) else None
    return None

def link_icon(icon, url):
    """F637: the line icon as a link to url (RATING_LINKS on and a safe https URL), else the plain icon."""
    return f'<a href="{url}" target="_blank">{icon}</a>' if RATING_LINKS and url and RE_SAFE_HREF.fullmatch(url) else icon

def relink_line(line, url=None):
    """F637: one rating line with the icon in the form RATING_LINKS asks for. A link the line already has stays (it was written with
    this rating); a line without one takes url (the cached page of the source). Off: always the plain icon. Other lines unchanged."""
    m = RE_ICON_LEAD.match(line or '')
    if not m: return line
    old = None
    if m.group(1) and m.group(3) and (h_ := RE_A_OPEN.match(m.group(1))) and h_.group(2) is not None:
        old = html_lib.unescape(h_.group(2)).strip()
        if not RE_SAFE_HREF.fullmatch(old): old = None
    return link_icon(m.group(2), old or url) + line[m.end():]

def cached_rating_urls(key, asin=None):
    """F637: {source: page URL} from the caches only (no request) - for recycled lines and tools/block_links.py. Audible: the stored
    product (source_state 'aud') when it is still the book's ASIN or the related edition of an 'other_edition' book (the rule of the
    rating-only pass); Goodreads: goodreads_cache.json; Hardcover: hardcover_cache.json's slug."""
    out = {}
    aud = (SOURCE_STATE.get(key) or {}).get('aud') or {}
    if aud and (not asin or str(aud.get('asin') or '') == str(asin) or (RESULTS.get(key) or {}).get('status') == 'other_edition'):
        if u := rating_url('Audible', aud): out['Audible'] = u
    if u := rating_url('Goodreads', {'url': GR_CACHE.get(key)}): out['Goodreads'] = u
    if u := rating_url('Hardcover', HC_CACHE.get(key) or {}): out['Hardcover'] = u
    return out

def relink_block(block, links):
    """F637: the rating block with only its icons' link form changed (relink_line per source section, links: {source: url}); every other
    character stays as it is (no label / symbol / frame change)."""
    parts = re.split(r'(<br\s*/?>)', block or '')
    cur = None
    for i in range(0, len(parts), 2):
        seg = parts[i]; st = seg.lstrip(); lead = seg[:len(seg) - len(st)]
        if st.startswith(('⭐', '─')) and not RE_ICON_LEAD.match(st): cur = None; continue
        if m := RE_BLOCK_HEAD.match(st): cur = m.group(1); continue
        if cur: parts[i] = lead + relink_line(st, (links or {}).get(cur))
    return ''.join(parts)

def relink_description(desc, key, asin=None):
    """F637 (one-time library pass, tools/block_links.py): the description with the rating block's icons in the RATING_LINKS form from
    cached data, or None when nothing changes. The same helpers as the normal run (relink_line, cached_rating_urls)."""
    m = RE_RATING_BLOCK.search(desc or '')
    if not m: return None
    nb = relink_block(m.group(0), cached_rating_urls(key, asin))
    new = desc[:m.start()] + nb + desc[m.end():]
    return new if normalize_desc(new) != normalize_desc(desc) else None

def r1(v):
    """F279 (parallel review round 5): ONE rounding (half up) for the number AND the symbols - round(4.25, 1) gave 4.2 while the symbols
    showed 4 1/2 (89 books)."""
    from decimal import Decimal, ROUND_HALF_UP
    try: return float(Decimal(str(safe_float(v))).quantize(Decimal('0.1'), ROUND_HALF_UP))
    except Exception: return 0.0

def source_lines(src, d):
    """Rating lines of one source, or None if it has no usable rating."""
    if not d: return None
    L = LABELS.get(RATING_LABELS, LABELS['en'])
    if RATING_MIN_COUNT and int(d.get('count', 0) or 0) < RATING_MIN_COUNT: return None
    if src == 'Audible':
        if int(d.get('count', 0) or 0) <= 0: return None
        lines = [f"Audible ({d.get('count')}):"]; u_ = rating_url(src, d)  # F637: all three icons link to the same product page
        if v := d.get('overall'): lines.append(f"{link_icon('🏆', u_)} {moon_rating(r1(v))} {r1(v)} / 5 - {L['overall']}")
        if v := d.get('performance'): lines.append(f"{link_icon('🎙️', u_)} {moon_rating(r1(v))} {r1(v)} / 5 - {L['performance']}")
        if v := d.get('story'): lines.append(f"{link_icon('📖', u_)} {moon_rating(r1(v))} {r1(v)} / 5 - {L['story']}")
        return lines
    if src in ('Hardcover', 'Goodreads') and (not d.get('count') or not is_valid_rating(d.get('val'))): return None  # F280: no 'Goodreads (0):' header
    lines = [f"{src} ({d.get('count', 0)}):"]
    if (v := d.get('val')) and is_valid_rating(v): lines.append(f"{link_icon('🏆', rating_url(src, d))} {moon_rating(r1(v))} {r1(v)} / 5 - {L['rating']}")
    return lines

# user 2026-11-17 ("very carefully, it must not break my descriptions"): advertising lines in FRONT of Audible's text. Only the FIRST
# paragraph, only when EVERY sentence of it is one of these patterns (collected from the library), at most 250 characters, and at least
# DESC_MIN_LEN characters of text stay. Quotes, reviews, taglines and sentences that mix praise with content are never touched.
PROMO_SENTENCES = [re.compile(x, re.I) for x in (
    r"brought to you by [\w&.,' -]{2,40}",
    r"(?:an? |the )?(?:#1 |number one |instant |international |internationally )*(?:new york times|usa today|wall street journal|sunday times|washington post)"
    r"\s*-?\s*best[- ]?sell(?:er|ing)(?: (?:phenomenon|series|novel))?",
    r"(?:(?:the )?[\w' :-]{2,60} (?:is|are) )?now an? (?:original |major |epic |hit |new )*(?:amazon |netflix |prime video |hbo |tv |television )*"
    r"(?:series|show|film|movie|motion picture)(?: (?:on|from|streaming on) [\w ]{2,30})?(?:,? starring [\w .,'&-]{2,80})?",
    r"the inspiration for the (?:netflix|hbo|amazon|prime video|tv) (?:series|show|film) [\w' :-]{1,40}",
    r"(?:with )?over [\d.,]+ (?:million|thousand) [\w' -]{0,40}sold\b[^.!]{0,140}",
    # audit 2026-11-28 (Wayward Galaxy 2: '<p><b>Coming this summer, the sequel you've all b-b-been waiting for....</b></p>'): time-bound
    # announcements - they are wrong as soon as the book is out
    r"coming (?:soon|this (?:spring|summer|fall|autumn|winter|year)|in (?:january|february|march|april|may|june|july|august|september|october|november|december|\d{4}))"
    r"(?:[,:;]? [\w'’ ,-]{0,80})?",
    r"(?:pre-?order|available|out) (?:now|today)(?:[,:;!]? [\w'’ ,-]{0,60})?",
    # F332 (parallel review round 7): 'SOON TO BE A MAJOR MOTION PICTURE' (Children of Blood and Bone, Dune Messiah), 'Preorder your copy today',
    # 'This title will be streaming in Audible Plus through September 1st, 2021.' (7 Cradle books)
    r"(?:[\w' :-]{2,60} )?soon to be an? (?:original |major |epic |hit |new )*(?:amazon |netflix |prime video |hbo |tv |television )*(?:series|show|film|movie|motion picture)",
    r"pre-?order your copy (?:now|today)",
    r"this title will be streaming in audible plus through [\w ,]{3,40}",
)]

def strip_promo_lead(html):
    """Audible summary without leading advertising (see PROMO_SENTENCES): a first paragraph, or a BOLD lead inside the first
    paragraph ('<p><b>Brought to you by Penguin.</b> Murder, Politics ...'), whose every sentence is advertising. Unchanged when in doubt."""
    if not html: return html
    def promo(lead):
        lead = re.sub(r'\s+', ' ', html_lib.unescape(re.sub(r'<[^>]+>', ' ', lead))).strip()
        if not lead or len(lead) > 250: return False
        sents = [x.strip(' *•–—-') for x in re.split(r'(?<=[.!])\s+|\s+[•*]\s+', lead) if x.strip(' *•–—-')]
        return bool(sents) and all(any(pt.fullmatch(x.rstrip(' .!')) for pt in PROMO_SENTENCES) for x in sents)
    out = html
    # F332: the Audible Plus note is the first SENTENCE of the text's paragraph (no own paragraph) - only this one exact sentence goes
    if (m_ := re.match(r'(?is)(\s*(?:<p[^>]*>)?\s*)this title will be streaming in audible plus through [\w ,]{3,40}\.\s*', out)) \
            and len(_plain_text(out[m_.end():])) >= DESC_MIN_LEN:
        out = m_.group(1) + out[m_.end():]
    for _ in range(3):  # 'Brought to you by Penguin.' + 'Over 1 million Discworld audiobooks sold ...' as two leads
        mb = re.match(r'(?is)(\s*(?:<p[^>]*>)?\s*)<(b|strong)>((?:(?!</?(?:b|strong)>).){1,300}?)</\2>', out)
        mp = re.match(r'(?is)\s*(?:<p[^>]*>)?(.*?)(?:</p>|<br\s*/?>)\s*(?:<br\s*/?>)?', out)
        if mb and promo(mb.group(3)):
            rest = mb.group(1) + re.sub(r'^(?:\s|<br\s*/?>)+', '', out[mb.end():], flags=re.I)
            rest = re.sub(r'^\s*<p[^>]*>\s*</p>\s*', '', rest)  # the bold lead was the whole first paragraph
        elif mp and promo(mp.group(1)):
            rest = out[mp.end():].lstrip()
        else: break
        if len(_plain_text(rest)) < DESC_MIN_LEN: break
        out = rest
    return out

# F475 (main-library dry run 2026-12-03, Lichtbringer 'Ungekürzte Lesung mit Bodo Primus ca. 27h 11min', Schattenblender '(Laufzeit ca.
# 17 h)'): a LAST paragraph of Audible's summary that only gives the reading / running time is no part of the blurb
RE_RUNTIME_NOTE = re.compile(
    r"(?i)(?:(?:un)?gekürzte\s+(?:lesung|ausgabe|fassung)(?:\s+(?:mit|von|durch)\s+[^.()<>]{2,80}?)?|(?:un)?abridged(?:\s+(?:reading|recording|edition))?"
    r"(?:\s+(?:by|read\s+by|narrated\s+by)\s+[^.()<>]{2,80}?)?)?[\s,.;:\u2013-]*\(?\s*(?:(?:gesamt)?laufzeit|spieldauer|running\s+time|run\s*time|length)?"
    r"\s*:?\s*(?:ca\.?|circa|approx\.?|approximately)?\s*\d{1,3}\s*(?:h|std\.?|stunden|hrs?\.?|hours?)(?:\s*(?:und\s*|and\s*)?\d{1,2}\s*(?:min\.?|minuten|minutes?))?\s*\)?\.?")


def strip_runtime_tail(html):
    """F475: Audible's summary without a last paragraph that is only a reading / running-time note (RE_RUNTIME_NOTE, <= 140 characters,
    >= DESC_MIN_LEN characters of text stay). Unchanged when in doubt."""
    if not html: return html
    m = re.search(r'(?is)(?:<br\s*/?>\s*|<p[^>]*>\s*)([^<]{1,140}?)\s*(?:</p>\s*)?$', html)
    if not m: return html
    note = re.sub(r'\s+', ' ', html_lib.unescape(m.group(1))).strip()
    if not note or not RE_RUNTIME_NOTE.fullmatch(note): return html
    rest = re.sub(r'(?is)(?:\s|<br\s*/?>|<p>\s*</p>)+$', '', html[:m.start()])
    return rest if len(_plain_text(rest)) >= DESC_MIN_LEN else html


def _refresh_line(text, url=None):
    """F281 (parallel review round 5): a recycled rating line kept its old labels (EN after a switch to DE) and symbols - both follow the
    current settings; symbols from the line's own number (also repairs old half-up rounding rows). F637: the icons' link form follows
    RATING_LINKS (relink_line; url = the cached page of this source, used when the line has no link yet)."""
    L = LABELS.get(RATING_LABELS, LABELS['en'])
    for o in LABELS.values():
        for k_ in ('overall', 'performance', 'story', 'rating'):
            if o[k_] != L[k_]: text = re.sub(rf'(/ 5 - ){re.escape(o[k_])}(?=$|<)', lambda m_: m_.group(1) + L[k_], text)
    text = re.sub(rf'({RATING_ICON_PAT} )(\S+?) (\d+(?:\.\d+)?)(?= / 5)', lambda m_: f"{m_.group(1)}{moon_rating(r1(m_.group(3)))} {r1(m_.group(3))}", text)
    return '<br>'.join(relink_line(x_.strip(), url) for x_ in re.split(r'<br\s*/?>', text))

def build_description(current_desc, fresh, old, links=None):
    """fresh: {source: data from this run}, old: {source: text from the existing block} (kept if nothing new).
    Sources appear in RATING_ORDER. links (F637): {source: cached page URL} for recycled lines without a link (cached_rating_urls)."""
    lines = [f"{BLOCK_RULE} {LABELS.get(RATING_LABELS, LABELS['en'])['head']} {BLOCK_RULE}"]
    for src in RATING_ORDER:
        if new := source_lines(src, fresh.get(src)): lines += new
        elif not fresh.get(src) and old.get(src) and RATING_MIN_COUNT and int((re.search(r'\((\d+)\)', str(old[src])) or [0, 0])[1]) < RATING_MIN_COUNT:
            continue  # F354: a recycled line below the minimum (source not asked this run) - F281 only covered fresh data
        elif fresh.get(src) and RATING_MIN_COUNT and int(fresh[src].get('count', 0) or 0) < RATING_MIN_COUNT: continue  # F281: below the minimum now - no old line
        elif old.get(src):
            stats['recycled'] += 1; lines.append(_refresh_line(old[src], (links or {}).get(src)))  # F281: current labels and symbols

    clean_d = RE_RATING_BLOCK.sub('', current_desc)
    clean_d = re.sub(r'(?s)^\s*\*\*Audible\*\*.*?---\s*\n*', '', clean_d)  # F282: only the old block at the start, never the user's text
    clean_d = re.sub(r'^(?:\s|<br\s*/?>|<p>\s*</p>)+', '', clean_d, flags=re.I).strip()  # F333: Audible's leading empty <p></p> (26 books)
    clean_d = re.sub(r'^[\]\)}]+(?=\s|<)\s*', '', clean_d)  # F407: a stray closing bracket in front of Audible's text (The Lost Plot)
    clean_d = clean_d.replace('\\r\\n', '<br>').replace('\\n', '<br>')  # description loop 2026-11-15: a literal '\n' from a source text
    clean_d = clean_d.replace('\u2029', '<br><br>').replace('\u2028', '<br>').replace('\r\n', '<br>').replace('\n', '<br>')  # F367: real line breaks / U+2028 (Scion)
    # F367: Audible's shop notes about a PDF companion (33 + 8 + 5 books) - only these fixed sentences, never 'Includes a bonus PDF of ...'
    clean_d = re.sub(r'(?i)(?:<p>\s*)?(?:<b>|<strong>)?\s*(?:PLEASE NOTE:\s*)?When you purchase this title, the accompanying (?:PDF|reference material) will be available in your (?:Audible )?Library[^.<]*\.(?:\s*</(?:b|strong)>)?(?:\s*</p>)?', '', clean_d)
    clean_d = re.sub(r'(?i)(?:<p>\s*)?Supplemental enhancement PDF accompanies the audiobook\.?(?:\s*</p>)?', '', clean_d)
    # F407 (round 34): two more fixed shop notes at the start of Audible's text (Gwendy's Magic Feather, Rendezvous with Rama)
    clean_d = re.sub(r'(?i)^(?:<p>\s*)?(?:<b>|<strong>)?\s*An? (?:FOREWORD|PREFACE|INTRODUCTION|AFTERWORD) BY [^<.!]{2,60} IS INCLUDED (?:ON|AS A|IN THE) PDF[.!]?\s*(?:</b>|</strong>)?(?:\s*</p>)?\s*', '', clean_d)
    clean_d = re.sub(r'(?i)^(?:<p>\s*)?(?:<b>|<strong>)?\s*This audiobook was re-recorded with a new narrator[^.<]*\.(?:\s*Please note that (?:written )?reviews[^.<]*\.)?\s*(?:</b>|</strong>)?(?:\s*</p>)?\s*', '', clean_d)
    clean_d = re.sub(r'^(?:\s|<br\s*/?>|<p>\s*</p>)+', '', clean_d, flags=re.I)  # F407 review: the lead again after the notes (start only: no rewrite of 26 texts for a trailing space)
    clean_d = re.sub(r'(?:<p>\s*)?In deiner Audible-Bibliothek findest du für dieses Hörerlebnis eine PDF-Datei mit zusätzlichem Material\.?(?:\s*</p>)?', '', clean_d)
    # F366 (parallel review round 18): sentences glued at import ('Prince of Thorns.The boy', 'series.But in 1991', 39 books) - only in the
    # text between tags, never in a URL or an abbreviation ('U.S.A.', 'e.g.')
    clean_d = re.sub(r'(?<=>)([^<]+)|^([^<]+)', lambda m_: re.sub(r'(?<=[a-z]{2}[.!?])(?=[A-Z][a-z]{2})', ' ', m_.group(0)) if not re.search(r'https?:|www\.', m_.group(0)) else m_.group(0), clean_d)
    clean_d = re.sub(r'(?is)<a\b[^>]*>(.*?)</a>', r'\1', clean_d)  # F364
    clean_d = re.sub(r'(?<=>)([^<]+)|^([^<]+)', lambda m_: re.sub(r'""+', '"', m_.group(0)), clean_d)  # F377: CSV-doubled quotes (21 books) - text only, never an attribute (class=""): no links ('adrift. So' auto-linked to adrift.so - Nothing but Brew Skies)
    clean_d = re.sub(r'(?<=[a-z,;])\s*<br\s*/?>\s*(?=[a-z])', ' ', clean_d)  # F364: a hard-wrapped source line ('But to <br />do so he must')
    clean_d = re.sub(r'(?:<br\s*/?>\s*){3,}', '<br><br>', clean_d, flags=re.I)  # 2026-11-16: Audible's '<br /><br /><br />' = an empty line too many
    if len(lines) == 1: return clean_d  # No ratings at all: don't write an empty rating block
    lines.append(BLOCK_END)
    if RATING_POSITION == 'bottom':
        clean_d = re.sub(r'(?:\s|<br\s*/?>)+$', '', clean_d, flags=re.I).strip()
        return (clean_d + "<br><br>" if clean_d else "") + "<br>".join(lines)
    return "<br>".join(lines) + "<br>" + clean_d

RESULTS, OVERRIDES = {}, {}  # loaded in main()

class ItemCapture(logging.Handler):
    """Collects the log lines of the book that is being processed (shown in the web UI problem view) - per thread."""
    def __init__(self): super().__init__()
    @property
    def lines(self):
        if not hasattr(_TL, 'item_lines'): _TL.item_lines = []
        return _TL.item_lines
    @lines.setter
    def lines(self, v): _TL.item_lines = v
    def emit(self, record):
        if len(self.lines) < 80: self.lines.append(record.getMessage().strip())
ITEM_LOG = ItemCapture()

def compare_view(title, authors, meta, abs_dur, aud, hc=None):
    """ABS vs Audible vs Hardcover side by side for the web UI (book page): [abs, audible, hardcover] per field (strings)."""
    aud, hc = aud or {}, hc or {}
    hser = '; '.join(f"{n} #{float(p):g}" if isinstance(p, (int, float)) else (f"{n} #{p}" if p else n) for n, p in (hc.get('series') or []) if n)
    mr = aud.get('meta_raw') or {}
    fmt_min = lambda s: f"{round(s / 60)} min" if s else ''
    ser = lambda xs: '; '.join(f"{x.get('name') or x.get('title')}{' #' + str(x.get('sequence') or x.get('part')) if (x.get('sequence') or x.get('part')) else ''}" for x in xs or [] if (x.get('name') or x.get('title')))
    return {
        'Titel': [title or '', aud.get('title_raw') or '', hc.get('title') or ''],
        'Autor': [', '.join(authors or []), ', '.join(aud.get('authors_raw') or []), ', '.join(hc.get('authors') or [])],
        'Sprecher': [', '.join(meta.get('narrators') or []), ', '.join(aud.get('narrators_raw') or []), ''],
        'Laufzeit': [fmt_min(abs_dur), fmt_min(aud.get('runtime_sec')), ''],
        'Reihe': [ser(meta.get('series')), ser(mr.get('series')), hser],
        'Verlag': [meta.get('publisher') or '', (mr.get('publisher') or {}).get('name') or '', ''],
        'Jahr': [str(meta.get('publishedYear') or ''), str(parse_release_year(mr.get('releaseDate')) or ''), ''],
        'Sprache': [meta.get('language') or '', mr.get('language') or '', ''],
        'ISBN': [meta.get('isbn') or '', '', ''],
    } if (aud.get('title_raw') or hc.get('title')) else {}


def set_result(key, lib_id, iid, title, authors, asin, status, reason, extra=None):
    if status != 'ok' and (why_ := net_guard.book_failed()):  # network outage: the old result stays (user 2026-11-24)
        logging.warning(f"      -> 🌐 Network outage during this book ({why_}): result not changed"); return
    RESULTS[key] = {'lib': lib_id, 'id': iid, 'title': title, 'author': ', '.join(authors or []), 'asin': asin,
                    'status': status, 'reason': reason, 'run': RUN_ID, 'dry_run': DRY_RUN,
                    'ts': datetime.now(timezone.utc).isoformat(timespec='seconds'), 'log': list(ITEM_LOG.lines), **(extra or {})}

def record_attempt(key, history, failed, recheck, complete=False, recheck_days=None):
    if not complete and (why_ := net_guard.book_failed()):  # network outage: no strike, the book is tried again next run
        logging.warning(f"      -> 🌐 No strike: network outage ({why_}) - tried again next run"); return
    with IO_LOCK: return _record_attempt(key, history, failed, recheck, complete, recheck_days)

def _record_attempt(key, history, failed, recheck, complete=False, recheck_days=None):
    """Track the result of one item. Nothing is persisted in DRY_RUN mode.
    - complete: done, next run after REFRESH_DAYS
    - recheck_days: counts as processed (no strike), but re-check early after N days
    - otherwise: strike in 'failed'; after MAX_FAIL_ATTEMPTS it is parked until REFRESH_DAYS"""
    if DRY_RUN:
        logging.info("      -> 🧪 DRY_RUN: history/failed not updated.")
        return
    now = datetime.now(timezone.utc)
    now_iso = now.isoformat(timespec='seconds')  # Always UTC
    recheck.pop(key, None)
    if complete or recheck_days:
        history[key] = now_iso; failed.pop(key, None)
        if recheck_days:
            recheck[key] = (now + timedelta(days=recheck_days)).isoformat(timespec='seconds')
            logging.info(f"      -> 🔁 Re-check scheduled in {recheck_days} day(s).")
    else:
        fails = failed.get(key, 0) + 1
        if fails >= MAX_FAIL_ATTEMPTS:
            logging.info("      -> 🛑 Max attempts reached."); history[key] = now_iso; failed.pop(key, None)
        else:
            failed[key] = fails; logging.warning(f"      -> ❌ Incomplete. Strike {fails}/{MAX_FAIL_ATTEMPTS}")
    rw_json(HISTORY_FILE, history)
    rw_json(FAILED_FILE, failed)
    rw_json(RECHECK_FILE, recheck)
    rw_json(NEW_PENDING_FILE, sorted(NEW_PENDING))  # F228 (parallel review round 3): a killed run lost it - the book's history was saved, its new-book rules ended
    save_source_caches()

# improvement 2026-12-01 (I4): source_state.json (3.8 MB) + the Hardcover / Goodreads caches were rewritten after EVERY book under IO_LOCK
# (188 ms, all workers waiting; ~1.6 GB of writes per 300-book run). They are rebuildable (a lost entry = the source is asked again):
# saved every SOURCE_SAVE_EVERY books and at the end of the run. The book's history / strikes stay per book.
SOURCE_SAVE_EVERY = 20
_SRC_SAVE_N = [0]

def save_source_caches(force=False):
    if DRY_RUN: return
    _SRC_SAVE_N[0] += 1
    if not force and _SRC_SAVE_N[0] % SOURCE_SAVE_EVERY: return
    rw_json(GR_CACHE_FILE, GR_CACHE); rw_json(HC_CACHE_FILE, HC_CACHE); rw_json(SOURCE_STATE_FILE, SOURCE_STATE)

def item_tags(item):
    """Collect tags from all places ABS may put them (root, media, media.metadata)."""
    media = item.get('media') or {}
    raw = (item.get('tags') or []) + (media.get('tags') or []) + ((media.get('metadata') or {}).get('tags') or [])
    return {t.strip() for t in raw if isinstance(t, str)}


def run_libraries(history, failed, recheck):
    """Collect the due books of ALL libraries into one pool, shuffle it and process BATCH_SIZE random books."""
    if ONLY_ITEMS:  # single-book mode (web UI fix / single book): exactly these books, due or not
        batch, listed = [], {}
        if LIBRARY_IDS and (bad_ := [k for k in ONLY_ITEMS if k.partition('_')[0] not in LIBRARY_IDS]):
            # F292 (parallel review round 5): a single-book run wrote to a library that is not configured (an e-book got a rating block)
            logging.warning(f"Single-book mode: {len(bad_)} book(s) of a library that is not configured - left out")
            # F302 (parallel review round 6): ONLY_ITEMS stays as it is - emptied, main() took the run for a FULL run (library tasks with writes)
            if not [k for k in ONLY_ITEMS if k not in bad_]: return
        only_ = [k for k in ONLY_ITEMS if not (LIBRARY_IDS and k.partition('_')[0] not in LIBRARY_IDS)]
        for lib_id in {k.partition('_')[0] for k in only_}:  # duplicate-ASIN guard needs the whole library, also in single-book mode
            try:
                load_series_names(lib_id)
                for it in abs_session.get(f"{ABS_URL}/api/libraries/{lib_id}/items").json()['results']:
                    listed[f"{lib_id}_{it['id']}"] = it  # author for the parallel lanes
                    note_listing_item(lib_id, it)
            except Exception as e:
                # code loop 2026-12-01 (F151): without the listing the duplicate-ASIN / ISBN guards know no owners - a single book (every
                # import) was processed anyway. Stopped; the web UI / quick mode starts it again
                logging.error(f"Could not load the library {lib_id} (ASIN owners for the duplicate guard): {e} - books NOT processed, next run")
                LISTING_FAILED.add(lib_id); return
        for k in only_:
            lib, _, iid = k.partition('_')
            batch.append(dict(listed.get(k) or {'id': iid, 'media': {}}, _lib=lib))
        logging.info(f"Single-book mode: {', '.join(only_)}")
        return process_queue(batch, history, failed, recheck)
    pool = []
    for lib in LIBRARY_IDS: pool += build_queue(lib, history, recheck)
    random.shuffle(pool)
    # run mode: build-up = the whole library over several runs (new books first); maintenance = new / changed books always + a small
    # random sample of the due ones. auto = build-up until every book was completed once.
    urgent = [it for it in pool if f"{it['_lib']}_{it['id']}" not in history or it.get('_manual_trigger') or it.get('_reverted')]
    # never processed books before 'manual updates' (loop 2026-11-15: an ABS rescan stamped ~1900 books as updated, 25 of them per run
    # pushed new books back by days); the order inside each group stays random
    urgent.sort(key=lambda it: f"{it['_lib']}_{it['id']}" in history)
    rest = [it for it in pool if it not in urgent]
    never = sum(1 for it in pool if f"{it['_lib']}_{it['id']}" not in history and f"{it['_lib']}_{it['id']}" not in failed)
    mode = RUN_MODE if RUN_MODE in ('buildup', 'maintain') else ('buildup' if never or not history else 'maintain')
    if REFRESH_DAYS == 0 and mode == 'maintain':  # 'refresh 0 = one complete pass' (2026-11-08: maintenance capped it to 334 + 30 books)
        mode = 'buildup'
        logging.info("Refresh 0 days = one complete pass: every due book is checked (maintenance sample not used)")
    if mode == 'maintain':
        batch = urgent[:MAX_BATCH_SIZE] + rest[:max(0, min(MAINTAIN_SAMPLE, MAX_BATCH_SIZE - len(urgent)))]
    else:
        batch = (urgent + rest)[:MAX_BATCH_SIZE]
    logging.info(f"Run mode: {mode}{' (auto)' if RUN_MODE not in ('buildup', 'maintain') else ''} - {len(urgent)} new/changed, {len(rest)} other due books")
    per_lib = defaultdict(int)
    for it in batch: per_lib[it['_lib']] += 1
    logging.info(f"Pool: {len(pool)} due books in {len(LIBRARY_IDS)} libraries. This run: {len(batch)} random books "
                 f"({', '.join(f'{l[:8]}: {n}' for l, n in per_lib.items()) or '-'})"
                 + (f", {len(pool) - len(batch)} follow in the next runs." if len(pool) > len(batch) else "."))
    process_queue(batch, history, failed, recheck)

LIB_SERIES_NAMES = {}  # lib -> {lower-case series names} (ABS series list): splits an unnumbered name off the listing's seriesName

def load_series_names(lib_id):
    try:
        r = abs_session.get(f"{ABS_URL}/api/libraries/{lib_id}/series", params={'limit': 5000, 'minified': 1}, timeout=60)
        LIB_SERIES_NAMES[lib_id] = {(x.get('name') or '').strip().lower() for x in r.json().get('results') or [] if x.get('name')}
    except Exception as e: logging.debug(f"series names of {lib_id} not loaded: {e}")

def split_series_name(s, known=None):
    """ABS listing 'seriesName' -> [(name, number)]. The listing joins all series with ', ' - and names may contain commas themselves
    ('Memory, Sorrow & Thorn #3, Das Geheimnis der Großen Schwerter #3'): a part ends at ' #<number>'. An UNNUMBERED name in front
    ('Elfhame, The Folk of the Air #1') is split off when it is a known library series and the glued name is none (2026-11-08: the
    glued name hid that The Cruel Prince and The Stolen Heir both held Folk of the Air #1)."""
    out, cur = [], ''
    for tok in str(s or '').split(', '):
        if cur and known and cur.strip().lower() in known and not any(k.startswith(f"{cur}, {tok}".strip().lower()) for k in known):
            out.append((cur.strip(), '')); cur = ''
        cur = f"{cur}, {tok}" if cur else tok
        if m := re.search(r' #(\S+)$', tok):
            out.append((cur[:len(cur) - len(m.group(0))].strip(), m.group(1))); cur = ''
    if cur.strip(): out.append((cur.strip(), ''))  # unnumbered rest (several unnumbered series cannot be told apart)
    return out

NARR_SPELL = {}  # folded narrator key -> Counter of the spellings in the library (round 4: 'Ramón de Ocampo' / 'Ramon De Ocampo')

def narr_fold(n):
    from abs_series import name_key
    # F370 (parallel review round 21): a doubled word from file tags ('Patricia Rodriguez Rodriguez') is the same narrator
    n = re.sub(r'(?i)\b(\w+)(?:\s+\1\b)+', r'\1', str(n or ''))
    return name_key(n)  # F97: '花澤香菜' / '小倉唯' were both '' - narrator_canonical could give one the other's name

def _edits(x, y):
    """Edit distance (Levenshtein) of two short words."""
    prev = list(range(len(y) + 1))
    for i, cx in enumerate(x, 1):
        cur = [i]
        for j, cy in enumerate(y, 1): cur.append(min(prev[j] + 1, cur[j - 1] + 1, prev[j - 1] + (cx != cy)))
        prev = cur
    return prev[-1]

def narr_variant(a, b):
    """The same narrator name with ONE word spelled differently: 'Stephen Kaplan' / 'Steven Kaplan', 'Cliff Kurt' / 'Cliff Kirk' (same first
    letter, >= 3 letters, at most 2 edits)."""
    ta, tb = fold_accents_s(a or '').lower().split(), fold_accents_s(b or '').lower().split()
    if len(ta) != len(tb) or len(ta) < 2: return False
    diff = [(x, y) for x, y in zip(ta, tb) if x != y]
    if len(diff) != 1: return False
    x, y = (re.sub(r'[^a-z]', '', w) for w in diff[0])
    return len(x) >= 3 and len(y) >= 3 and x[0] == y[0] and _edits(x, y) <= 2

def narr_respell(abs_n, aud_n):
    """Audible's narrator list when every ABS narrator is one of them, the same or spelled a little differently, and at least one is spelled
    differently (2026-11-26 'Rebel': 'Nile Bullock, Stephen Kaplan' from the file tags, Audible and the folder 'Steven Kaplan'). Else None."""
    if not abs_n or len(abs_n) != len(aud_n or []): return None
    used, changed = set(), False
    for a in abs_n:
        j = next((i for i, b in enumerate(aud_n) if i not in used and narr_fold(a) == narr_fold(b)), None)
        if j is None:
            j = next((i for i, b in enumerate(aud_n) if i not in used and narr_variant(a, b)), None); changed = changed or j is not None
        if j is None: return None
        used.add(j)
    return list(aud_n) if changed else None

NARR_DROP_PH = frozenset(NARR_PLACEHOLDERS - {'fullcast', 'afullcast', 'thefullcastfamily'})  # F618: 'Various' & co. - never next to real names

def _narr_lib_n(n):
    """F618: how many library books credit this narrator (all spellings with the same narr_fold, from the listing)."""
    c = NARR_SPELL.get(narr_fold(n))
    return sum(c.values()) if c else 0

def _narr_word_diff(a, b):
    """F618: the ONE differing word of two narrator names that narr_variant calls the same person ('' if none)."""
    if not narr_variant(a, b): return ''
    ta, tb = fold_accents_s(a or '').lower().split(), fold_accents_s(b or '').lower().split()
    return next(re.sub(r'[^a-z]', '', x) for x, y in zip(ta, tb) if x != y)

def _narr_short_of(x, b):
    """F619: x is b minus middle names / initials ('Laurie Winkel' / 'Laurie Catherine Winkel', 'Katherine McEwan' / 'Katharine Lee McEwan'):
    the last word the same, x's middle words in b's in order, b has more words; the first word the same or - 6+ letters, same first
    letter - one letter off."""
    w = lambda n: [t for t in (re.sub(r'[^a-z]', '', t) for t in fold_accents_s(n or '').lower().split()) if t]
    tx, tb = w(x), w(b)
    if len(tx) < 2 or len(tb) <= len(tx) or tx[-1] != tb[-1] or len(tx[-1]) < 2: return False
    f, g = tx[0], tb[0]
    if f != g and not (len(f) >= 6 and len(g) >= 6 and f[0] == g[0] and _edits(f, g) <= 1): return False
    it_ = iter(tb[1:-1])
    return all(m in it_ for m in tx[1:-1])

def narr_list_fix(names, aud_narr=None, authors=None, same_rec=False):
    """F618 (narrators loop round 1, 2026-12-08): conservative per-name cleanup of a narrator list. Returns (list, reasons).
    (b) two spellings of ONE person in the list ('Joy Osmanksi' + 'Joy Osmanski', Shadow of the Fox): the rare one goes - only when the
        dominant library form has >= 3 books, the other only this one, and the differing word has >= 6 letters ('Mark' / 'Mary', 'Karen' / 'Karin' never);
    (a) same recording on Audible (same_rec) spells a name one letter off ('Jonathan' / 'Johnathan McClain', Illuminae - narr_respell
        needs equal lists, Audible lists 11 names): the library's dominant form (>= 3 books, more than the ABS form), whatever the lengths;
    (e) F619: same recording on Audible names this narrator WITH middle names / initials ('Laurie Winkel' / 'Laurie Catherine Winkel',
        Stain + Jackson; 'Katherine McEwan' / 'Katharine Lee McEwan', A Reaper at the Gates): Audible's form when exactly one of its
        narrators fits (_narr_short_of), it is not in the list yet and the library has it at least as often as the ABS form;
    (c) 'Various' / 'Unknown' & co. next to real names go ('Dominic Hoffman, Various', The Starless Sea) - 'Full Cast' stays (F370);
    (d) a book AUTHOR in the list goes only when Audible's same recording lists real narrators WITHOUT him and another listed narrator of
        that recording stays ('Steven Pacey, Joe Abercrombie', Sharp Ends). Author-narrated books (Audible lists the author) stay.
    (f) F620: same recording on Audible lists a full-cast placeholder ('Full Cast' / 'A Full Cast' / 'full cast' / 'the full cast'; NOT
        Audible's literal 'the Full Cast Family') and ABS names only people of Audible's list, no placeholder at all, fewer than 5 (5+
        named = the full cast, user 2026-11-17; Audible's named list too): 'Full Cast' (library form) joins in Audible's position
        (Redwall 'Martin the Warrior' / 'The Bellmaker' / 'Outcast of Redwall': ['Brian Jacques'] -> ['Brian Jacques', 'Full Cast'])."""
    out, why = list(names or []), []
    real = lambda n: bool(n) and name_key(n) not in NARR_PLACEHOLDERS
    for x in list(out):  # (b)
        for y in list(out):
            if x in out and y in out and x != y and real(x) and real(y) and narr_fold(x) != narr_fold(y) and len(_narr_word_diff(x, y)) >= 6 \
                    and _narr_lib_n(y) >= 3 and _narr_lib_n(x) <= 1:
                out.remove(x); why.append(f"'{x}' is a misspelling of '{y}'")
    aud_narr = [n for n in (aud_narr or []) if n]
    if same_rec and aud_narr:  # (a)
        for i, x in enumerate(list(out)):
            if not real(x) or narr_fold(x) in {narr_fold(b) for b in aud_narr}: continue
            have_ = {narr_fold(y) for y in out}
            c_ = [b for b in aud_narr if real(b) and narr_fold(b) not in have_ and narr_variant(x, b)]
            if len(c_) == 1 and _narr_lib_n(c_[0]) >= 3 and _narr_lib_n(c_[0]) > _narr_lib_n(x):
                out[i] = narrator_canonical(c_[0]); why.append(f"'{x}' -> '{out[i]}' (spelling of Audible's same recording and the library)")
        for i, x in enumerate(list(out)):  # (e) F619
            if not real(x) or narr_fold(x) in {narr_fold(b) for b in aud_narr}: continue
            have_ = {narr_fold(y) for y in out}
            c_ = [b for b in aud_narr if real(b) and _narr_short_of(x, b)]
            if len(c_) == 1 and narr_fold(c_[0]) not in have_ and _narr_lib_n(c_[0]) >= max(1, _narr_lib_n(x)):
                out[i] = narrator_canonical(c_[0]); why.append(f"'{x}' -> '{out[i]}' (full name on Audible's same recording, the library's form)")
    if any(real(n) for n in out) and any(n and name_key(n) in NARR_DROP_PH for n in out):  # (c)
        why.append(f"{[n for n in out if n and name_key(n) in NARR_DROP_PH]} next to real names")
        out = [n for n in out if not (n and name_key(n) in NARR_DROP_PH)]
    a_keys = {name_key(a) for a in (authors or []) if a and name_key(a)}
    if same_rec and a_keys and (ak_ := narr_keys(aud_narr)):  # (d)
        drop_ = [n for n in out if real(n) and name_key(n) in a_keys and not (narr_keys([n]) & ak_)]
        rest_ = [n for n in out if n not in drop_]
        if drop_ and narr_keys(rest_) & ak_:
            out = rest_; why.append(f"{drop_} is the author - Audible's same recording names only {aud_narr}")
    fc620_ = lambda n: bool(n) and bool(re.fullmatch(r'(?i)\s*(?:an?|the)?\s*full[\s-]*cast\s*', n))  # NOT 'the Full Cast Family'
    if same_rec and (j620_ := next((i for i, b in enumerate(aud_narr) if fc620_(b)), None)) is not None:  # (f) F620
        ppl_ = [n for n in out if real(n)]
        aud_ppl_ = [b for b in aud_narr if real(b)]
        if ppl_ and len(ppl_) == len(out) and len(ppl_) < 5 and len(aud_ppl_) < 5 and not any(n and 'fullcast' in name_key(n) for n in out) \
                and all(narr_fold(n) in {narr_fold(b) for b in aud_ppl_} for n in ppl_):
            pre_ = {narr_fold(b) for b in aud_narr[:j620_]}
            at_ = max([i + 1 for i, n in enumerate(out) if narr_fold(n) in pre_], default=0)
            out = out[:at_] + ['Full Cast'] + out[at_:]
            why.append(f"'Full Cast' from Audible's same recording ({aud_narr})")
    return out, why

def narrator_canonical(n):
    """The library's most used spelling of this narrator (ties: the one with accents / initials with periods)."""
    c = NARR_SPELL.get(narr_fold(n))
    if not c or len(c) < 2: return n
    # F372: a spelling WITHOUT a doubled word wins a tie ('Patricia Rodriguez' over 'Patricia Rodriguez Rodriguez')
    return max(c.items(), key=lambda kv: (kv[1], re.sub(r'(?i)\b(\w+)(?:\s+\1\b)+', r'\1', kv[0]) == kv[0], kv[0] != fold_accents(kv[0]), kv[0].count('.'), kv[0]))[0]

def note_listing_item(lib_id, it):
    """Library-wide facts from the listing: ASIN/ISBN owners (duplicate guards), runtimes, and which books share a series number."""
    key, md_ = f"{lib_id}_{it['id']}", (it.get('media') or {}).get('metadata') or {}
    for n_ in [x.strip() for x in str(md_.get('narratorName') or '').split(', ') if x.strip()]:
        with IO_LOCK:
            from collections import Counter as _C
            NARR_SPELL.setdefault(narr_fold(n_), _C())[n_] += 1
    if a := md_.get('asin'): ASIN_OWNERS.setdefault(a, set()).add(key)
    KEY_ASIN[key] = md_.get('asin'); KEY_LANG[key] = map_language(md_.get('language')) if md_.get('language') else None
    if KEY_LANG[key] and (a0_ := _first_author(md_.get('authorName'))):
        with IO_LOCK:
            from collections import Counter as _C
            AUTHOR_LANG.setdefault((lib_id, name_key(a0_)), _C())[KEY_LANG[key]] += 1
    KEY_DUR[key] = (it.get('media') or {}).get('duration')
    if t_ := normalize_title_text(md_.get('title') or ''): TITLE_OWNERS.setdefault((lib_id, t_), set()).add((key, _first_author(md_.get('authorName'))))
    if i_ := normalize_isbn(md_.get('isbn')): ISBN_OWNERS.setdefault(i_, set()).add(key)
    if (an_ := [a.strip() for a in str(md_.get('authorName') or '').split(',') if a.strip()]) and len(an_) == 1:
        with IO_LOCK: SOLO_AUTHORS[name_key(an_[0])] = SOLO_AUTHORS.get(name_key(an_[0]), 0) + 1
    fp_ = [p.strip().lower() for p in str(it.get('relPath') or '').replace('\\', '/').split('/') if p.strip()][:-1]
    if len(fp_) >= 2:
        with IO_LOCK: FOLDER_SERIES.setdefault((lib_id, '/'.join(fp_)), []).append(
            {sn_.strip().lower() for sn_, _ in split_series_name(md_.get('seriesName'), LIB_SERIES_NAMES.get(lib_id)) if sn_})
    for sn_, q_ in split_series_name(md_.get('seriesName'), LIB_SERIES_NAMES.get(lib_id)):
        if sn_:
            SERIES_BOOKS.setdefault((lib_id, sn_.lower()), []).append({'num': q_, 'title': md_.get('title'), 'asin': md_.get('asin'), 'key': key, 'subtitle': md_.get('subtitle'),
                                                                     'lang': map_language(md_.get('language')), 'author': _first_author(md_.get('authorName')), 'name': sn_,
                                                                     'author_name': str(md_.get('authorName') or '').split(',')[0].strip(),
                                                                     'year': md_.get('publishedYear'), 'narr': md_.get('narratorName')})  # F623: series_neighbour_years; F629: narrators
            f_ = SERIES_FACTS.setdefault((lib_id, sn_.lower()), {'n': 0, 'authors': set(), 'folders': set(), 'name': sn_, 'langs': {}})
            f_['n'] += 1; f_['authors'] |= {_first_author(md_.get('authorName'))}
            SERIES_AUTHORS.setdefault((lib_id, sn_.lower()), set()).update(name_key(a_) for a_ in str(md_.get('authorName') or '').split(',') if a_.strip())
            for a_ in {name_key(a_) for a_ in str(md_.get('authorName') or '').split(',') if a_.strip()}:
                SERIES_AUTHOR_N[(lib_id, sn_.lower(), a_)] = SERIES_AUTHOR_N.get((lib_id, sn_.lower(), a_), 0) + 1
            if q_: f_['numbered'] = f_.get('numbered', 0) + 1
            if (l_ := map_language(md_.get('language'))) and str(md_.get('language')).lower() not in ('und', 'mul', 'zxx'):
                f_['langs'][l_] = f_['langs'].get(l_, 0) + 1
            pp_ = str(it.get('relPath') or '').split('/')
            if len(pp_) >= 3: f_['folders'].add(pp_[1].strip().lower())
        if sn_ and q_:
            # title + ASIN: two volumes with the SAME title ('Reborn to Master the Blade' 3 and 4, both #4 in ABS) are two books
            SEQ_TITLES.setdefault((lib_id, sn_.lower(), q_.strip()), set()).add(normalize_title_text(md_.get('title') or '') + ('|' + md_['asin'] if md_.get('asin') else ''))
            SEQ_WORKS.setdefault((lib_id, sn_.lower(), q_.strip(), map_language(md_.get('language')) or ''), set()).add(normalize_title_text(md_.get('title') or ''))

ITEM_PATHS_FILE = os.path.join(SCRIPT_DIR, 'item_paths.json')  # key -> [path, title, author] of the last run (moved-item guard)
_GUARD_STOP = {'the', 'and', 'der', 'die', 'das', 'und', 'von', 'book', 'band', 'teil', 'vol', 'volume', 'part', 'des', 'les'}

def _guard_toks(x):
    x = unicodedata.normalize('NFKD', str(x or '')).encode('ascii', 'ignore').decode().lower()
    return {t for t in re.sub(r'[^a-z0-9]+', ' ', re.sub(r"['`\u2019]", '', x)).split() if len(t) > 2 and t not in _GUARD_STOP}

def guard_moved_items(lib_id, items):
    """ABS took over the entry of ANOTHER book for a newly added folder (2026-11-10: 'The Ambassador's Mission' added -> ABS moved the
    'The Orb of Cairado' entry, with all its metadata, onto the new folder; the Orb folder had no entry any more). Cause in ABS 2.x: the
    folder watcher matches a NEW folder to an existing entry by inode only (LibraryScanner findLibraryItemByItemToItemInoMatch) without
    checking that the entry's own folder is gone, and Unraid's /mnt/user (shfs) inode numbers are not stable, so a stale stored inode
    can equal the new folder's. Guard: an entry whose path changed since the last run while NEITHER its title NOR its author appears in
    the new path is no move - it is a takeover. It is not processed (its metadata belongs to the other book), goes on the review list,
    and a library scan gives the other book's folder its entry back. Real moves (renamed folder, reorganized author folder) keep a word
    of the title or the author in the path and pass."""
    old = rw_json(ITEM_PATHS_FILE) or {}
    if not isinstance(old, dict): old = {}
    snap, keep, suspects = dict(old), [], []
    for it in items:
        key, path = f"{lib_id}_{it.get('id')}", it.get('path') or ''
        md = ((it.get('media') or {}).get('metadata') or {})
        title, author = md.get('title') or '', md.get('authorName') or ''
        prev = old.get(key)
        if prev and path and prev[0] != path and not prev[3:4] == [True]:
            ptoks = _guard_toks(path)
            ttoks, atoks = _guard_toks(prev[1] or title), _guard_toks(prev[2] or author)
            if (ttoks or atoks) and not (ttoks & ptoks) and not (atoks & ptoks):
                suspects.append((key, title, prev[0], path))
                snap[key] = [prev[0], prev[1], prev[2], True]  # stays flagged until the user decides / the entry fits its folder
                continue
        if prev and prev[3:4] == [True]:
            ptoks = _guard_toks(path)
            if not (_guard_toks(title) & ptoks) and not (_guard_toks(author) & ptoks) and not (OVERRIDES.get(key) or {}).get('identity') and \
                    not any(x.get('key') == key and x.get('kind') == 'moved' and x.get('status') not in (None, 'open') for x in (rw_json(REVIEW_FILE) or [])):
                continue  # still the other book's metadata: not processed until fixed
        snap[key] = [path, title, author]
        keep.append(it)
    for key, title, was, now in suspects:
        logging.warning(f"   ⛔ ABS moved the entry '{title}' from '{was}' to the NEW folder '{now}' (inode takeover): not processed, review list")
        add_review(key, title, 'moved', now, f"ABS gave the newly added folder '{now}' the entry (and all metadata) of '{title}' from "
                   f"'{was}'. The metadata belongs to the other book. Set the right ASIN for this folder ('another book') - the other "
                   f"folder gets a new entry from the library scan.", evidence=[was, now])
    if suspects and not DRY_RUN:
        try:
            abs_session.post(f"{ABS_URL}/api/libraries/{lib_id}/scan", timeout=30)
            logging.info("   🔄 Library scan started: the other book's folder gets its entry back")
        except Exception as e: logging.warning(f"   Library scan not started: {e}")
    if not DRY_RUN:
        live = {f"{lib_id}_{it.get('id')}" for it in items}
        snap = {k: v for k, v in snap.items() if not k.startswith(f"{lib_id}_") or k in live}
        rw_json(ITEM_PATHS_FILE, snap)
    return keep

META_FP_FILE = os.path.join(SCRIPT_DIR, 'meta_fingerprints.json')  # key -> metadata fingerprint seen at the last queue build

def meta_fingerprint(item, legacy=False):
    """What a person can change on a book (listing fields): a scan that only refreshes inode/path keeps it.
    2026-11-17 (2101 book folders renamed): only the cover's FILE NAME counts - a renamed folder changes the cover path, not the cover.
    legacy=True: the old formula (full cover path) - stored fingerprints of it are taken over silently (see build_queue)."""
    media = item.get('media') or {}; md = media.get('metadata') or {}
    keys_ = ('title', 'subtitle', 'authorName', 'narratorName', 'seriesName', 'genres', 'publishedYear', 'publisher', 'description', 'isbn',
             'asin', 'language', 'explicit', 'abridged')
    cover = media.get('coverPath') if legacy or not media.get('coverPath') else 'cover:' + os.path.basename(str(media.get('coverPath')))
    raw = json.dumps([md.get(k) for k in keys_] + [cover, sorted(media.get('tags') or []), round(float(media.get('duration') or 0)),
                      media.get('numAudioFiles') or media.get('numTracks')], ensure_ascii=False, sort_keys=True, default=str)
    import hashlib
    return hashlib.sha1(raw.encode('utf-8')).hexdigest()[:16]

def build_queue(lib_id, history, recheck):
    """Due books of one library (new, manually changed, due for refresh, re-checks). Each item gets '_lib'."""
    logging.info(f"--- Library: {lib_id} ---")
    try:
        r = abs_session.get(f"{ABS_URL}/api/libraries/{lib_id}/items")
        if getattr(r, 'status_code', 200) == 404:
            # F232 (parallel review round 3): a library deleted in ABS stopped the library tasks in EVERY run (load failure)
            logging.warning(f"Library {lib_id} does not exist in ABS any more - left out (remove it in the settings)"); return []
        j_ = r.json(); items = j_['results']
        # F110: an EMPTY library ('Non-Fiction Books' after every book moved) only counts as empty when ABS says total 0 - its old results
        # stayed in the web UI for ever; a transiently empty answer without that total removes nothing
        empty_ok_ = not items and getattr(r, 'status_code', 200) == 200 and j_.get('total') == 0
    except Exception as e:
        logging.error(f"Lib Error: {e}"); LISTING_FAILED.add(lib_id); return []  # F151: library-wide reports of this run are not written
    if (pod_ := [it for it in items if it.get('mediaType') not in (None, 'book')]):
        # F231 (parallel review round 3): a podcast library was processed like books (title-only Hardcover matches, writes on podcasts)
        logging.info(f"   {len(pod_)} item(s) of library {lib_id} are no books (podcasts) - left out"); items = [it for it in items if it.get('mediaType') in (None, 'book')]
    raw_keys_ = {f"{lib_id}_{it.get('id')}" for it in items}  # before the moved-item guard: a held-back book still exists
    items = guard_moved_items(lib_id, items)
    fp_store = rw_json(META_FP_FILE) or {}
    fp_skipped = 0

    # --- NEW QUEUE LOGIC (UTC ONLY) ---
    work_queue = []
    count_new, count_due, count_manual, count_recheck, count_locked, count_rating = 0, 0, 0, 0, 0, 0
    now = datetime.now()
    now_utc = datetime.now(timezone.utc)

    load_series_names(lib_id)
    for it in items: note_listing_item(lib_id, it)
    open_review_ = {x.get('key') for x in (rw_json(REVIEW_FILE) or []) if isinstance(x, dict) and x.get('status', 'open') == 'open'
                    and x.get('kind') in REVIEW_RECHECK_KINDS}
    if (n_ap := review_drop_applied(lib_id, items)):
        logging.info(f"🧹 {n_ap} review entr{'y' if n_ap == 1 else 'ies'}: the proposal is in ABS already (removed from the review list)")
    if items or empty_ok_:  # books deleted in ABS leave the web UI's result list (they showed up as 'same ASIN twice', 2026-11-09)
        alive = {f"{lib_id}_{it['id']}" for it in items}
        with IO_LOCK:
            gone = [k for k in RESULTS if k.startswith(lib_id + '_') and k not in alive]
            for k in gone: RESULTS.pop(k, None)
        if gone: logging.info(f"Results of {len(gone)} book(s) no longer in ABS removed from the result list")
        with IO_LOCK: PENDING_MANUAL.difference_update({k for k in PENDING_MANUAL if k.startswith(lib_id + '_') and k not in raw_keys_})  # F519
        q_ = rw_json(REVIEW_FILE) or []
        if (n_ := review_drop_missing({x.get('key') for x in q_ if isinstance(x, dict) and str(x.get('key') or '').startswith(lib_id + '_')
                                       and x.get('key') not in raw_keys_ and x.get('status', 'open') == 'open'})):
            logging.info(f"{n_} review entr{'y' if n_ == 1 else 'ies'} of books no longer in ABS removed from the review list")

    for item in items:
        key = f"{lib_id}_{item['id']}"

        # lock_all items never enter the queue (no batch slot, no sleep)
        if 'lock_all' in item_tags(item):
            count_locked += 1
            r_ = RESULTS.setdefault(key, {'lib': lib_id, 'id': item['id'], 'title': ((item.get('media') or {}).get('metadata') or {}).get('title'),
                                          'status': 'ignored', 'reason': 'lock_all'})
            r_.update(status='ignored', reason='lock_all')  # F339: also an EXISTING entry (the Goodreads mode asked the book again every cycle)
            r_['locks'] = sorted(t for t in item_tags(item) if t.startswith('lock_'))  # lock report (status page)
            continue
        
        if key not in history:
            work_queue.append(item); count_new += 1
            continue
            
        last_run_str = history.get(key)
        try:
            if "T" in last_run_str: 
                 last_run_dt = datetime.fromisoformat(last_run_str)
            else:
                 # Legacy entries (old script) only store the date. Treat them as end of day,
                 # otherwise the script's own edits later that day look like manual updates.
                 last_run_dt = datetime.strptime(last_run_str, "%Y-%m-%d") + timedelta(days=1) - timedelta(seconds=61)
            
            # Ensure last_run_dt is UTC-aware for comparison
            if last_run_dt.tzinfo is None:
                last_run_dt = last_run_dt.replace(tzinfo=timezone.utc)
        except Exception: last_run_dt = datetime(2000, 1, 1, tzinfo=timezone.utc)

        abs_updated = item.get('updatedAt')
        is_manual_update = False
        
        if abs_updated:
            try:
                # Case A: Integer (Unix Timestamp in ms)
                if isinstance(abs_updated, int):
                    abs_dt = datetime.fromtimestamp(abs_updated / 1000, timezone.utc)
                # Case B: String (ISO 8601) - Usually ends in Z (UTC)
                else:
                    t_str = abs_updated.replace("Z", "+00:00")
                    abs_dt = datetime.fromisoformat(t_str)
                
                # Buffer: Ignore updates made by script itself (last run + 60s; also our later writes: apply, symbol rewrite, library task)
                journal_last(key, 'asin')
                try: own_dt = datetime.fromisoformat(_OWN_TS[key]) if key in _OWN_TS else None
                except ValueError: own_dt = None
                if own_dt and own_dt.tzinfo is None: own_dt = own_dt.replace(tzinfo=timezone.utc)
                if abs_dt > (max(last_run_dt, own_dt or last_run_dt) + timedelta(seconds=60)):
                    is_manual_update = True
                    # ABS also stamps an item when a scan only refreshes its inode/path (mover, 2026-11-10: ~1900 'manual updates',
                    # 25 per run): a manual update needs a changed metadata fingerprint (unknown fingerprint: as before)
                    if fp_store.get(key) and fp_store[key] in (meta_fingerprint(item), meta_fingerprint(item, legacy=True)):
                        is_manual_update = False; fp_skipped += 1
            except Exception: 
                pass
        if key in PENDING_MANUAL: is_manual_update = True  # F519: queued as manual update earlier, not processed yet

        recheck_due = False
        if key in recheck:
            try: recheck_due = now_utc >= datetime.fromisoformat(recheck[key])
            except ValueError: recheck_due = True

        watch = watch_changes(key, item)
        if watch != 'reverted' and block_lost(key, item):
            logging.info(f"  ↩️ '{(item.get('media') or {}).get('metadata', {}).get('title')}': rating block missing in the description (ABS rescan?) - checked again")
            watch = 'reverted'
        if watch == 'reverted':
            item['_recheck'] = True; item['_reverted'] = True
            work_queue.append(item); count_recheck += 1
            continue
        SST.seed(SOURCE_STATE, key, last_run_dt.isoformat(timespec='seconds'), audible_ok=(RESULTS.get(key) or {}).get('status') in ('ok', 'other_edition'),
                 gr_known=key in GR_CACHE, hc_known=key in HC_CACHE)  # first run with source_state.json: take over what is known
        if is_manual_update:
            item['_manual_trigger'] = True
            work_queue.append(item); count_manual += 1
        elif (now - last_run_dt.replace(tzinfo=None)).days >= refresh_for(key):
            work_queue.append(item); count_due += 1
        elif recheck_due:
            item['_recheck'] = True
            work_queue.append(item); count_recheck += 1
        elif key in open_review_ and (now - last_run_dt.replace(tzinfo=None)).days >= REVIEW_RECHECK_DAYS:
            # audit 2026-11-28 ('A Tangled Road to Justice': an 'incomplete' entry of 26.11. that a re-run would have dropped stayed for weeks -
            # REFRESH_DAYS is 100): a book on the review list is checked again after REVIEW_RECHECK_DAYS, so done entries leave the list
            item['_recheck'] = True
            work_queue.append(item); count_recheck += 1
        elif due := [s_ for s_ in SST.due_sources(SOURCE_STATE, key, enabled_sources(), REFRESH_DAYS, new_release=NEW_RELEASE) if s_ != 'audible']:
            item['_rating_only'] = due  # Audible is fresh: only the missing rating sources are asked
            work_queue.append(item); count_rating += 1

    count_fresh = len(items) - count_locked - len(work_queue)
    if fp_skipped: logging.info(f"   {fp_skipped} book(s) with a newer ABS time stamp but unchanged metadata (scan / file move): no manual update")
    if not DRY_RUN:  # the state seen now is the reference for the next run (also after our own writes of this run: they are stamped)
        # F187 (parallel review 2026-12-02): a manual update that is queued but not processed in this run (batch full, source down, abort)
        # kept its new fingerprint as the reference - it never counted as a manual update again. Its old reference stays until processed
        manual_ = {f"{lib_id}_{it['id']}" for it in work_queue if it.get('_manual_trigger') or it.get('_reverted')}  # F394: re-checks too
        fp_store.update({f"{lib_id}_{it['id']}": meta_fingerprint(it) for it in items if f"{lib_id}_{it['id']}" not in manual_ or not fp_store.get(f"{lib_id}_{it['id']}")})
        rw_json(META_FP_FILE, fp_store)
    logging.info(f"Due: {count_new} New, {count_manual} Manual Updates, {count_due} Due, {count_recheck} Re-checks, {count_rating} only missing ratings ({count_locked} locked via lock_all). "
                 f"{count_fresh} books are up to date (refreshed within the last {REFRESH_DAYS} days).")
    stats['skipped'] += count_locked
    for it in work_queue: it['_lib'] = lib_id
    with IO_LOCK: MANUAL_QUEUED.update(f"{lib_id}_{it['id']}" for it in work_queue if it.get('_manual_trigger') or it.get('_reverted'))  # F519
    return work_queue

def gr_book_series(meta, aud):
    """[(series name, number)] of this book from ABS and from the Audible product (for the Goodreads series match)."""
    out = [(x.get('name'), x.get('sequence')) for x in (meta.get('series') or []) if x.get('name') and x.get('sequence')]
    for cs in ((aud or {}).get('meta_raw') or {}).get('series') or []:
        n = cs.get('name') or cs.get('title')
        m_ = re.search(r'\d+(?:\.\d+)?', str(cs.get('part') or cs.get('sequence') or ''))
        if n and m_: out.append((n, m_.group(0)))
    return list(dict.fromkeys(out))

def rewrite_block(block, swap):
    """One rating block with swapped symbols (swap: old symbol -> new) and the line frame instead of the old '⭐' frame."""
    # 5 symbols in a row ('🌕🌕🌕🌗🌑'): only those runs are swapped, never a symbol in the user's own text
    tok = '(?:' + '|'.join(re.escape(k) for k in sorted(swap, key=len, reverse=True)) + ')'  # emoji may be 2 code points (❤️)
    # the symbols of one rating line: after the line icon (🏆 🎙️ 📖), before the value - 1-5 of them (sets without an empty one)
    # F283 (parallel review round 5): symbol-for-symbol left 1-4 symbols when the old set had no empty one - rebuilt from the line's number
    tgt_ = next((t_ for t_ in RATING_SYMBOL_SETS.values() if set(swap.values()) <= set(t_)), None)  # the set the symbols go to
    nb = re.sub(f'({RATING_ICON_PAT} )((?:{tok}){{1,5}}) (\\d+(?:\\.\\d+)?)(?= /)', lambda x: f"{x.group(1)}{moon_rating(r1(x.group(3)), tgt_)} {r1(x.group(3))}", block)
    # the old '⭐' frame becomes the line frame (head and end line)
    nb = re.sub(r'^((?:<br\s*/?>\s*)*)⭐\s*((?:Ratings|Bewertungen)[^<]*?)\s*(?=<br)', lambda x: f"{x.group(1)}{BLOCK_RULE} {x.group(2)} {BLOCK_RULE}", nb)
    nb = re.sub(r'(<br\s*/?>\s*)⭐(?=\s*(?:<|$))', lambda x: x.group(1) + BLOCK_END, nb)
    return nb

def label_names_other_volume(label, series):
    """F374 (parallel review round 24): a series label subtitle whose NUMBER is none of the book's own series numbers names a sub-series
    or another series ('Shadow of Terra, Book 2' on The Duchy of Terra #8) - it stays. Same number or no number ('A Novel in the Safehold
    Series', 'Peter Grant, Book 2' on Rivers of London #2) = the book's own label: it goes."""
    nums = set()
    for v in extract_volume(label or ''):
        try: nums.add(f"{float(v):g}")
        except ValueError: pass
    own = set()
    for x in series or []:
        try: own.add(f"{float(str(x.get('sequence') or '').strip()):g}")
        except ValueError: pass
    return bool(nums - own)  # F376: 'Chainfire Trilogy, Part 2, Sword of Truth, Book 10' names a sub-series number too - it stays

def _aud_series_list(aud_series):
    """Audible's series of a product (meta_raw 'series': name + part) as [{'name', 'sequence'}] - only entries with a name and a number."""
    return [{'name': (x.get('name') or '').strip(), 'sequence': str(x.get('part') or '').strip()} for x in aud_series or []
            if isinstance(x, dict) and (x.get('name') or '').strip() and str(x.get('part') or '').strip()]

def new_book_subtitle(sub, folder_series, aud_series, lang=None, title=None):
    """F450 (shadow test 2026-12-03 P5): the subtitle a NEW book takes from Audible, judged with the folder series AND Audible's series of
    the verified recording. The label checks knew only the folder series: Mort / Hogfather in the folder series 'Death' got 'Discworld,
    Book 4' / '(Discworld Novel 26)', the German Harry Potter (folder 'Harry Potter (Rufus Beck)') 'Harry Potter 4', Casual Farming
    'Slow Living LitRPG (Sowing Season, Book 1)'. Audible's series counts only as the book's OWN label under another name (F373 / F374:
    a sub-series label is its only mention - 'Forgotten Realms: Transitions, Book 2' on The Pirate King = Legend of Drizzt #21 and
    'Shadow of Terra, Book 2' on Duchy of Terra #8 stay): its number is the folder series' number, Audible names the folder series as a
    part of it ('Discworld: Death'), or the folder series is an edition of it ('Harry Potter (Rufus Beck)'); without a folder series every
    Audible series. Also the own label in other words ('(Farmer Mage, Book 2)' on Battle Mage Farmer #2) and an omnibus range of the own
    entry ('The Titan Series, Book 1, 2' on Titan #1-2, the title names its parts) - not on a pack ("Legend of the Arch Magus: Publisher's
    Pack 3" keeps 'Legend of the Arch Magus, Book 5, 6' like the library, F80: the subtitle says which books it holds)."""
    from abs_series import clean_series_label_subtitle as _csl, _same_series_name as _ssn
    if not sub: return sub
    fs = [dict(x) for x in folder_series or [] if isinstance(x, dict) and (x.get('name') or '').strip()]
    aud = _aud_series_list(aud_series)
    pl = lambda s: ' ' + re.sub(r'^the\s+', '', re.sub(r'[\W_]+', ' ', fold_accents(s or '').lower()).strip()) + ' '
    num = lambda q: float(q) if re.fullmatch(r'\d+(?:\.\d+)?', str(q or '').strip()) else None
    f_nums = {num(x.get('sequence')) for x in fs} - {None}

    def related(a):
        if not fs or num(a['sequence']) in f_nums: return True
        pa = pl(a['name'])
        return pa.strip() != '' and any(pa in pl(f['name']) or any(o is not a and pa in pl(o['name']) and pl(f['name']) in pl(o['name']) for o in aud) for f in fs)
    ser = fs + [a for a in aud if related(a)]
    m = re.search(r'(?i)(?:^|\()\s*([^()]+?),?\s+(?:book|volume|vol\.)\s+(\d+(?:\.\d+)?)\s*\)?\s*$', sub.strip())
    if m and len(pl(m.group(1)).split()) >= 2 and any(num(x.get('sequence')) == float(m.group(2)) and set(pl(m.group(1)).split()) <= set(pl(x['name']).split()) for x in ser):
        ser.append({'name': m.group(1).strip(), 'sequence': m.group(2)})
    s = _csl(sub, ser, lang)
    # F463 (shadow test 2026-12-03 P6, Confessor 'Chainfire Trilogy, Part 3, Sword of Truth, Book 11'): labels joined by ', ' - one of
    # them the book's own (folder) label, every other one a label of Audible's series of this recording -> none
    from abs_series import joined_label_parts as _jlp, _subtitle_label as _stl
    if s and (jp_ := _jlp(s)) and any(_stl(p, ser) for p in jp_) and all(_stl(p, ser + aud) for p in jp_): return ''
    m = re.match(r'(?i)^(.+?),?\s+(?:books?|volumes?|vol\.)\s+(\d+)\s*(?:,|-|–|&|and)\s*(\d+)$', (s or '').strip())
    if m and not re.search(r'(?i)\b(?:pack|box(?:ed)?\s*set|collection|omnibus|bundle|books?\s*\d)', title or '') and any(_ssn(m.group(1), x['name']) and re.sub(r'\s+', '', str(x.get('sequence') or '')) == f"{int(m.group(2))}-{int(m.group(3))}" for x in ser): return ''
    if s and own_label617(s, fs, aud_series): return ''  # F617: the loop's verdict on such a subtitle, already on the first run
    return s

def own_label617(sub, folder_series, aud_series):
    """F617 (new-book path = loop rules, 2026-12-08): Audible's subtitle of a NEW book that the title / subtitle field loop removed from the
    library - the new-book fill wrote it back on the first run: (a) F558 tagline of one of Audible's series of this recording ('A Texas
    Reckoners Novel' on Lux, Audible 'Texas Reckoners series' #1 = Reckoners #4); (b) a label with the book's OWN number (folder series, or
    Audible's entry of the same series in another reading order: 'Book Six' on Ranger's Apprentice (chronological order) #7 = '(published
    order)' #6) that is the whole subtitle or follows an own series name ('Eisenhorn: Warhammer 40,000 Book 4'), or sits in a long (> 70
    chars, F587's marketing length) line ("The Mystery of Morrigan Crow Book 4: Step boldly into this fantastical children's series").
    A sub-series label naming another Audible series of the recording stays (F373: its only mention - 'Shadow of Terra, Book 2',
    'Legend of Drizzt: Dark Elf Trilogy, Book 1'). True = not taken."""
    from abs_series import series_tagline558 as _st558, _label_text as _lt, _same_series_name as _ssn
    s = (sub or '').strip()
    aud = _aud_series_list(aud_series)
    if not s: return False
    if aud and _st558(s, aud): return True
    base = lambda n: re.sub(r'(?i)\s*[(\[][^()\[\]]*\border\b[^()\[\]]*[)\]]\s*$', '', str(n or '')).strip()
    fs = [x for x in folder_series or [] if isinstance(x, dict) and (x.get('name') or '').strip()]
    own = fs + [a for a in aud if not fs or any(_ssn(base(a['name']), base(f['name'])) for f in fs)]
    nums = {float(q) for x in own if re.fullmatch(r'\d+(?:\.\d+)?', q := str(x.get('sequence') or '').strip())}
    lt = _lt(s)
    if not nums or not {float(n) for n in re.findall(r'(?i)(?:\b(?:book|vol\.?|volume|band|teil|part)|#)\s*(\d+(?:\.\d+)?)\b', lt)} & nums: return False
    pl = lambda x: ' ' + re.sub(r'^the\s+', '', re.sub(r'[\W_]+', ' ', fold_accents(base(x)).lower()).strip()) + ' '
    if any(pl(a['name']).strip() and pl(a['name']) in pl(s) for a in aud if not any(_ssn(base(a['name']), base(o['name'])) for o in own)): return False
    if len(s) > 70: return True
    m = re.match(r'(?i)^(.*?)[\s,:\-–]*\b(?:book|vol\.?|volume|band|teil|part)\s*(\d+(?:\.\d+)?)\s*$', lt)
    if not m or float(m.group(2)) not in nums: return False
    head = m.group(1).strip(' ,:-–')
    # F639 (import check 2026-12-11, 'A Jack Ryan Novel, Book 21' on 'A Jack Ryan Novel (chronological order)' #22 / '(publication order)' #21):
    # the head is compared with the name without its reading-order note
    return not head or any(_ssn(re.split(r'\s*:\s+', head)[0], o['name']) or _ssn(re.split(r'\s*:\s+', head)[0], base(o['name'])) for o in own)

def identity_subtitle(sub, series, lang=None, aud_series=None):
    """F451 (shadow test 2026-12-03 P5): the identity switch (an ASIN you confirmed as ANOTHER book) took Audible's subtitle as it came -
    The Two Week Curse got the marketing tail 'A Military Portal Fantasy LitRPG Series' that the book step had just dropped (F170). The
    subtitle goes through the same checks: own series label (series = the identity's Audible series), marketing tail, generic kind
    ('A Novel'), a series label of the book's own number. Returns the subtitle to write ('' = none)."""
    from abs_series import clean_series_label_subtitle as _csl, marketing_subtitle as _mks
    if sub and aud_series is not None and not new_book_subtitle(sub, [], aud_series, lang):
        return ''  # F501 (round 50): the same own-series label checks as a new book ('Last Dragonslayer Book 3' on '...Chronicles' #3)
    s = _csl(sub, series or [], lang) if sub else ''
    s = (s or '').strip()
    if s and (_mks(s) or RE_GENERIC_SUBTITLE.fullmatch(s)): return ''
    if s and RE_SERIES_LABEL_SUB.fullmatch(s) and not label_names_other_volume(s, series):
        return label_subtitle_keep(s) or ''  # F472: a real subtitle in label form keeps its real part
    return s

def number_only_in_label(cur, new, series):
    """F635 (import 2026-12-09, 'Zone War: Zone War Series, Book 1' -> Audible 'Zone War' + subtitle 'Zone War Series, Book 1'): the number
    sits only in a series label glued AFTER Audible's title - the volume's own name IS the series name, nothing is dropped. True = take new."""
    rest_ = re.match(r'(?i)^' + re.escape((new or '').strip()) + r'\s*[:,\-\u2013\u2014]\s*(.+)$', (cur or '').strip())
    if not rest_ or not (new or '').strip(): return False
    lbl_ = re.sub(r'(?i)[\s,]*(?:(?:vol\.?|volume|book|band|teil|part|#)\s*)?\d+(?:\.\d+)?\s*$', '', rest_.group(1))
    lbl_ = normalize_title_text(re.sub(r'(?i)\s+(?:series|saga|trilogy|cycle|chronicles|reihe)$', '', lbl_.strip()))
    return bool(lbl_) and any(isinstance(x, dict) and normalize_title_text(x.get('name') or '') in (lbl_, lbl_ + ' series') for x in series or [])

def title_drops_volume(cur, new, series):
    """F454 (shadow test 2026-12-03 P5, 'Hell Mode - Volume 1' -> Audible's 'Hell Mode'): Audible's title of a new book is only the name of
    one of the book's series while the current title carries that series' own number - taking it would drop the volume. True = keep."""
    nn = normalize_title_text(new or '')
    if not nn or re.search(r'\d', new or ''): return False
    # regression 2026-12-03: only a number AT THE END of the current title ('Hell Mode - Volume 1') - 'Children of Time, Book 1:
    # Children of Time' names the book itself after the label, Audible's 'Children of Time' drops nothing
    mt_ = re.search(r'(?i)(?:vol\.?|volume|book|band|teil|part|#)?\s*(\d+(?:\.\d+)?)\s*$', cur or '')
    nums = [mt_.group(1)] if mt_ else []
    if number_only_in_label(cur, new, series): return False
    for x in series or []:
        if not isinstance(x, dict): continue
        # F461 (shadow test 2026-12-03 P6, Mushoku Tensei 8 books): Audible's title 'Mushoku Tensei' is only the FIRST words of the series
        # 'Mushoku Tensei: Jobless Reincarnation' #20 - 'Mushoku Tensei - Jobless Reincarnation, Vol. 20' lost its volume too
        sn = normalize_title_text(x.get('name') or '')
        if sn != nn and not sn.startswith(nn + ' '): continue
        q = str(x.get('sequence') or '').strip()
        if re.fullmatch(r'\d+(?:\.\d+)?', q) and any(float(n) == float(q) for n in nums): return True
    return False

def folder_series_spelling(cur, aud_series):
    """F461: a kept title that starts with the folder form of Audible's two-part series name ('Mushoku Tensei - Jobless Reincarnation,
    Vol. 20' for 'Mushoku Tensei: Jobless Reincarnation') takes that name's ':' like its sibling volumes. None = no such start."""
    for x in aud_series or []:
        n = str((x or {}).get('name') or '').strip()
        f = n.replace(': ', ' - ')
        if ': ' in n and (cur or '').startswith(f) and (len(cur) == len(f) or cur[len(f)] in ', '): return n + cur[len(f):]
    return None

def _series_prefix_split(new, cur, series):
    """F460: new = one of the series names (+ its own number, also Roman) + ':' / '.' / ' - ' + cur -> (head, separator, tail), else None."""
    from abs_series import _same_series_name as _ssn, _roman as _rn
    nc = normalize_title_text(cur or '')
    ser = [x for x in series or [] if isinstance(x, dict) and (x.get('name') or '').strip()]
    if not nc or not new or not ser: return None
    for m in re.finditer(r'\s*(?::|\.|\s[-–])\s+', new):
        head, tail = new[:m.start()].strip(), new[m.end():].strip()
        if not head or normalize_title_text(tail) != nc: continue
        hm = re.match(r'^(.*?\S)\s+(\d+(?:\.\d+)?|[IVXL]{1,6})$', head)
        name, num = (hm.group(1), hm.group(2)) if hm else (head, None)
        val = (float(num) if num[0].isdigit() else float(_rn(num))) if num else None
        for x in ser:
            q = str(x.get('sequence') or '').strip()
            if (_ssn(name, x['name']) and (val is None or (re.fullmatch(r'\d+(?:\.\d+)?', q) and float(q) == val))) or (hm and _ssn(head, x['name'])):
                return head, m.group(0), tail
    return None

def series_prefix_title(new, cur, series):
    """F460 (shadow test 2026-12-03 P6, 16 books): Audible's title of a new book = one of the book's / Audible's series names (+ its own
    number, also Roman) + ':' / '.' / ' - ' + the current title ("Ajax's Ascension: The Baron", 'Book of the Dead 2: Sacrifice', 'Otherland
    3: Mountain of Black Glass', 'The Dark Tower VI: Song of Susannah', 'Drachenelfen - Die letzten Eiskrieger'). The series field holds
    the prefix and the library keeps the folder titles. Returns the current title in Audible's spelling (the tail) - None = no such prefix."""
    sp_ = _series_prefix_split(new, cur, series)
    return sp_[2] if sp_ else None

def label_title_keeps(cur, aud_t, aud_sub, series):
    """F460: Audible's title is only a label of the book's own series ('Dark Tower IV' on The Dark Tower #4). The title to keep: the
    current one when Audible's subtitle IS it ('Wizard and Glass') or when it is the same label in the folder's spelling ('The Dark Tower
    III'; not with a zero-padded file-name number), the folder's 'label - subtitle' with ':' ('The Dark Tower I - The Gunslinger' ->
    'The Dark Tower I: The Gunslinger'). A genre tagline as subtitle ('An Isekai LitRPG') keeps nothing. None = Audible's rules."""
    from abs_series import series_label as _sl, _label_text as _lt, _roman as _rn, marketing_subtitle as _mks

    def num(t):
        t = (t or '').strip()
        if rm_ := re.match(r'^(.*\S)\s+([IVXL]{1,6})$', t): t = f"{rm_.group(1)} {_rn(rm_.group(2))}"
        lb_ = _sl(_lt(t), series or [])
        return float(lb_[1]) if lb_ else None
    a = num(aud_t)
    if a is None or not cur: return None
    if num(cur) == a and not re.search(r'\b0\d', cur): return cur
    s = (aud_sub or '').strip()
    if not s or _mks(s) or RE_GENERIC_SUBTITLE.fullmatch(s) or (re.match(r'(?i)^an?\s', s) and re.search(
            r'(?i)\b(?:litrpg|gamelit|progression|cultivation|xianxia|wuxia|isekai|dungeon[- ]core|novel|saga|adventure|fantasy|thriller)\b', s)): return None
    if normalize_title_text(s) == normalize_title_text(cur): return cur
    sp_ = _series_prefix_split(cur, s, series)
    if not sp_: return None
    return f"{sp_[0]}: {s}" if sp_[1].strip() in ('-', '–') else cur

def _prefix_named(t, name):
    """F466: the title starts with the series name (+ a number, also Roman) + ':' / '.' / ' - ' ('Space Team: The Hunt for Reduk Topa')."""
    from abs_series import _same_series_name as _ssn
    for m in re.finditer(r'\s*(?::|\.|\s[-–])\s+', t or ''):
        h = t[:m.start()].strip()
        if h and (_ssn(h, name) or _ssn(re.sub(r'\s+(?:\d+(?:\.\d+)?|[IVXL]{1,6})$', '', h), name)): return True
    return False

def series_prefix_siblings(lib_id, key, new, cur, series):
    """F466 (P6 refinement): F460 strips Audible's series prefix - unless the book's OTHER volumes in the library (same series, from the
    listing: SERIES_BOOKS) mostly carry that prefix too (>= half, at least one: The Remaining, Syl, Awaken Online, Space Team keep
    'Series: Title' like their siblings; Ajax's Ascension / Drachenelfen volumes without it stay stripped). True = take Audible's title."""
    from abs_series import _same_series_name as _ssn
    sp_ = _series_prefix_split(new, cur, series)
    if not sp_: return False
    head = sp_[0]
    hn = re.sub(r'\s+(?:\d+(?:\.\d+)?|[IVXL]{1,6})$', '', head)
    if hn == head and own_prefix_title574(new, series): return False  # F574 (user 2026-12-07): the full own name without a number goes always
    own = {normalize_title_text(cur), normalize_title_text(new)}
    books = {}
    for x in series or []:
        n = str((x or {}).get('name') or '').strip()
        if not n or not (_ssn(hn, n) or _ssn(head, n)): continue
        for b in SERIES_BOOKS.get((lib_id, n.lower())) or []:
            t = str(b.get('title') or '').strip()
            if t and b.get('key') != key and normalize_title_text(t) not in own: books[normalize_title_text(t)] = t
    pre = [t for t in books.values() if _prefix_named(t, hn)]
    return bool(pre) and len(pre) * 2 >= len(books)

def title_word_repair(new, cur):
    """F462 (shadow test 2026-12-03 P6): Audible's title with ONE word cut short ('Mushoku Tensei: Jobless Reincarnatio, Vol. 18', the
    other volumes say 'Reincarnation') - that word as the current (folder) title writes it. Only one missing letter, never a plural s."""
    wn, wc = re.findall(r'\w+', new or ''), re.findall(r'\w+', cur or '')
    if len(wn) != len(wc): return new
    diff = [(a, b) for a, b in zip(wn, wc) if a.lower() != b.lower()]
    if len(diff) != 1: return new
    a, b = diff[0]
    if len(a) >= 6 and not a.isdigit() and len(b) == len(a) + 1 and b.lower().startswith(a.lower()) and b[-1].lower() != 's':
        return re.sub(rf'\b{re.escape(a)}\b', a + b[-1], new, count=1)
    return new

def audible_title_label_cut(t, series, cur=None):
    """F455 (shadow test 2026-12-03 P5, 'Sea of Swords' -> Audible's 'Sea of Swords: Legend of Drizzt: Paths of Darkness, Book 3'): a new
    book does not take the series label Audible appends after ': ' (RE_SERIES_LABEL_SUB) - only when the label names one of the book's /
    Audible's series (a number in it), and the rest is neither only a series name ('The Godling Chronicles: The Reborn King, Book 6') nor
    only a volume label ('Volume 4: My Quiet Blacksmith Life in Another World, Book 4'). Returns the title (cut or as it was)."""
    m = re.match(r'^(.+?):\s+(.+)$', t or '')
    if not m: return t
    head, tail = m.group(1).strip(), m.group(2).strip()
    if not RE_SERIES_LABEL_SUB.fullmatch(tail) or re.fullmatch(r'(?i)(?:vol\.?|volume|book|part|band|teil|#)\s*\d+(?:\.\d+)?', head): return t
    ser = [x for x in series or [] if isinstance(x, dict) and (x.get('name') or '').strip()]
    if any(normalize_title_text(head) == normalize_title_text(x['name']) for x in ser): return t
    pl = lambda s: ' ' + re.sub(r'[\W_]+', ' ', fold_accents(s or '').lower()).strip() + ' '
    named = any(pl(x['name']).strip() and pl(x['name']) in pl(tail) for x in ser)
    if cur is not None:
        # pre-deploy review: 'Neon Genesis Evangelion: ANIMA, Vol. 2' / 'Star Wars: Thrawn Ascendancy, Book 1' - the tail IS the book's
        # title (its series name is in the current title) or the head shares no word with it: nothing is cut
        cw_ = set(pl(cur).split())
        if any(pl(x['name']).strip() and pl(x['name']) in pl(cur) and pl(x['name']) in pl(tail) for x in ser) or not (set(pl(head).split()) & cw_): return t
    return head if named and re.search(r'\d', tail) else t

def hc_series_foreign(name, hc, title, aud_title=None, book_lang=None):
    """F453 (shadow test 2026-12-03 P5, the German 'Alice im Wunderland' got Hardcover's "Alice's Adventures in Wonderland" #1): Hardcover's
    featured series is no series for an EMPTY series field when it is only Hardcover's own title (the English work's name) or, on a book
    that is not English, Hardcover's book is the original under another title (its series name is in the original's language)."""
    nt = normalize_title_text
    ht = str((hc or {}).get('title') or '')
    if nt(name or '') and nt(name) == nt(ht): return True
    bl = map_language(book_lang)
    if bl and bl != 'English' and ht and max(title_similarity(title or '', ht), title_similarity(aud_title or '', ht) if aud_title else 0) < 0.75: return True
    return False

def rewrite_symbols_pass():
    """'Change all rating symbols' (user 2026-11-09): every rating block gets the symbols of RATING_ICONS - the existing values are kept,
    only full / half / empty symbols are swapped (any known set, also the old 5-star one). Journaled; lock_description respected."""
    new = RATING_SYMBOL_SETS.get(RATING_ICONS, RATING_SYMBOL_SETS['moons'])
    swap = {'⚫': new[2]}  # the dark empty place of the short-lived '⭐✨⚫' set
    for st in RATING_SYMBOL_SETS.values():
        for i, ch in enumerate(st):
            if ch: swap.setdefault(ch, new[i])
    swap.update({ch: new[i] for st in RATING_SYMBOL_SETS.values() for i, ch in enumerate(st) if st == new and ch})
    # the library listing already carries description + tags: one request per library instead of one per book (user 2026-11-09: was ~7 min)
    items = []
    for lib in LIBRARY_IDS:
        try: items += [(lib, it) for it in abs_session.get(f"{ABS_URL}/api/libraries/{lib}/items").json().get('results') or []]
        except Exception as e: logging.error(f"Library {lib}: {e}")
    logging.info(f"Rating symbols -> {RATING_ICONS} ({''.join(new)}) for {len(items)} book(s){' - DRY RUN' if DRY_RUN else ''}")
    from abs_series import expand_locks
    todo, n_locked = [], 0
    for lib, it in items:
        meta = (it.get('media') or {}).get('metadata') or {}
        cur = meta.get('description') or ''
        m = RE_RATING_BLOCK.search(cur)
        if not m: continue
        block = m.group(0)
        nb = rewrite_block(block, swap)
        if nb == block: continue
        if 'lock_description' in expand_locks(item_tags(it)): n_locked += 1; continue
        todo.append((it['id'], f"{lib}_{it['id']}", meta, cur.replace(block, nb)))
    def write(t):
        iid, key, meta, desc = t
        try: return bool(abs_update(iid, key, meta.get('title'), {'description': desc}, meta, 'rating_symbols'))
        except requests.exceptions.RequestException as e:  # F103: one timed-out write stopped the pass (ex.map re-raises)
            logging.warning(f"  ⚠️ {meta.get('title')}: not written ({type(e).__name__}) - try again later"); return False
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=4) as ex:  # ABS handles a few parallel writes well; each PATCH costs ~0.1-0.2 s on its side
        n_changed = sum(ex.map(write, todo))
    logging.info(f"Rating symbols changed in {n_changed} book(s){' (planned, DRY RUN)' if DRY_RUN else ''}; {n_locked} locked book(s) kept")

def remove_ratings_pass():
    """Remove the rating lines of REMOVE_RATINGS from the rating block of every book (ONLY_ITEMS or all libraries).
    Journaled like every write (undo restores the old description); lock_description respected. The source is paused for the
    book until REFRESH_DAYS, so the next scan does not add it right back (switch the source off to keep it away for good)."""
    # whole library: the listing carries description + tags (one request instead of one per book); single books: the item itself
    items = []
    if ONLY_ITEMS:
        for key in ONLY_ITEMS:
            try: items.append((key, abs_session.get(f"{ABS_URL}/api/items/{key.partition('_')[2]}", params={'expanded': 1}).json()))
            except Exception as e: logging.warning(f"  {key}: {e}")
    else:
        for lib in LIBRARY_IDS:
            try: items += [(f"{lib}_{it['id']}", it) for it in abs_session.get(f"{ABS_URL}/api/libraries/{lib}/items").json().get('results') or []]
            except Exception as e: logging.error(f"Library {lib}: {e}")
    logging.info(f"Remove ratings ({', '.join(sorted(REMOVE_RATINGS))}) from {len(items)} book(s){' - DRY RUN' if DRY_RUN else ''}")
    from abs_series import expand_locks
    todo, n_locked = [], 0
    for key, it in items:
        meta = (it.get('media') or {}).get('metadata') or {}
        cur = meta.get('description') or ''
        old = parse_rating_block(cur)
        gone = [src for src in old if src in REMOVE_RATINGS]
        if not gone: continue
        if 'lock_description' in expand_locks(item_tags(it)):
            n_locked += 1; logging.info(f"  🔒 {meta.get('title')}: description locked, ratings kept"); continue
        nb_ = build_description('', {}, {k: v for k, v in old.items() if k not in REMOVE_RATINGS}, cached_rating_urls(key, meta.get('asin')))  # F637
        m_ = RE_RATING_BLOCK.search(cur)  # F284 (parallel review round 5): only the block is replaced - the text around it stays byte for byte
        # F306 (parallel review round 6): the block regex takes the <br>s BEFORE a bottom block - they come back; at the top no extra <br>
        todo.append((key, meta, gone, ((cur[:m_.start()] + nb_ + cur[m_.end():]) if m_.start() == 0 else
                                       (cur[:m_.start()] + ('<br><br>' + nb_ if nb_ else '') + cur[m_.end():])) if m_ else cur))
    def write(t):
        key, meta, gone, new = t
        try: ok_ = abs_update(key.partition('_')[2], key, meta.get('title'), {'description': new}, meta, 'ratings_removed')
        except requests.exceptions.RequestException as e:  # F103: one timed-out write stopped the pass (ex.map re-raises)
            logging.warning(f"  ⚠️ {meta.get('title')}: not written ({type(e).__name__}) - try again later"); return False
        if not ok_: return False
        logging.info(f"  {'WOULD REMOVE' if DRY_RUN else 'removed'}: {meta.get('title')} - {', '.join(gone)}")
        if not DRY_RUN:
            with IO_LOCK:
                for src in gone: SST.record(SOURCE_STATE, key, src.lower(), 'absent', why='rating removed by you')
        return True
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=4) as ex: n_changed = sum(ex.map(write, todo))
    if not DRY_RUN: rw_json(SOURCE_STATE_FILE, SOURCE_STATE)
    logging.info(f"Ratings removed from {n_changed} book(s){' (planned, DRY RUN)' if DRY_RUN else ''}; {n_locked} locked book(s) kept")

REAPPLY_FIELDS = ('title', 'series', 'authors', 'narrators')
_JOURNAL_LAST = {}
_BLOCK_KEYS = {}  # key -> our last description write had a rating block (filled with _JOURNAL_LAST)
_OWN_TS = {}  # key -> time of our last real write (any task: scan, apply, symbol rewrite...) - not a 'manual update' in the next run
_UNDONE_VAL = {}  # (key, field) -> values of writes YOU undid: never written again (abs_update)
_UNDONE_TAGS = {}  # key -> tags (lower case) a tags write YOU undid had added (F163)


def _undone_ids():
    if '_ids' not in _UNDONE_VAL:
        ids = set()
        try:
            # F543 (round 78): errors='replace' - a line cut inside a multi-byte char raised UnicodeDecodeError for the whole file
            for l in open(os.path.join(SCRIPT_DIR, 'undone.jsonl'), encoding='utf-8', errors='replace'):
                try: ids.add(json.loads(l)['id'])
                except (ValueError, KeyError, TypeError): pass
        except OSError: pass
        _UNDONE_VAL['_ids'] = ids
    return _UNDONE_VAL['_ids']

def cover_undone(key):
    """F351 (parallel review round 11): the newest real cover write of this book was undone by you - the fill must not set it again."""
    if '_cover_last' not in _UNDONE_VAL:
        last = {}
        try:
            for l in open(CHANGES_FILE, encoding='utf-8', errors='replace'):  # F543 (round 78): a torn multi-byte char skips one line only
                if '"cover"' not in l: continue
                try: e = json.loads(l)
                except ValueError: continue
                if not isinstance(e, dict): continue  # F543
                if e.get('field') == 'cover' and not e.get('dry_run') and e.get('key'): last[e['key']] = f"{e['run']}|{e['item']}|{e['field']}|{e['ts']}"
        except OSError: pass
        _UNDONE_VAL['_cover_last'] = last
    return _UNDONE_VAL['_cover_last'].get(key) in _undone_ids()

def cover_due(iid, asin):
    """F351: a cover that only came in the 1215 px fallback ('<asin>@small:<date>') is tried in original size again after 30 days."""
    st = str(COVER_STATE.get(iid) or '')
    if st == cover_token(asin): return False
    if st.startswith(f"{asin}@small:"):
        try: return (datetime.now() - datetime.fromisoformat(st.split(':', 1)[1])).days >= 30
        except ValueError: return True
    return True

def block_lost(key, item):
    """Our rating block is gone from the description (an ABS rescan of the book folder reloads the old description - 86 Vol. 6,
    2026-11-09: block written, files touched, ABS rescanned the item; the description is not in last_written, so nothing noticed it
    until REFRESH_DAYS). Due again unless lock_description."""
    journal_last(key, 'asin')  # loads the journal once
    if not _BLOCK_KEYS.get(key): return False
    md = (item.get('media') or {}).get('metadata') or {}
    if 'description' not in md or RE_RATING_BLOCK.search(md.get('description') or ''): return False
    from abs_series import expand_locks
    return 'lock_description' not in expand_locks(item_tags(item))
def _undo_sig(field, v):
    """F236: comparable form of a description BODY (rating block aside) / a chapter list (starts to the second, titles)."""
    if field == 'description': return normalize_desc(RE_RATING_BLOCK.sub('', str(v or '')))
    try: return json.dumps([(round(float(c.get('start') or 0)), str(c.get('title') or '').strip()) for c in v or []], ensure_ascii=False)
    except (AttributeError, TypeError, ValueError): return ''

def undone_before(key, field, v):
    """F236: this description body / chapter list was written by us before and you undid it."""
    journal_last(key, 'asin')
    return bool(v) and _undo_sig(field, v) in _UNDONE_VAL.get((key, field + '_v'), ())

# F270 (parallel review round 4): Audible's series LABEL as subtitle on new books ('Peter Grant, Book 2', 'Alcatraz, Book 3', 'A Novel in the
# Safehold Series (#6)', "Gaunt's Ghosts: Warhammer 40,000, Book 5") - the series field says that; ~40 books since 24.11.
RE_SERIES_LABEL_SUB = re.compile(r"(?i)(?:.{2,90}?,\s*(?:book|volume|vol\.?|part|band|teil)\s*(?:\d+(?:\.\d+)?|[ivxlc]+|one|two|three|four|five|six|seven|eight|nine|ten)"
                                 r"|an?\s+novel\s+(?:in|of)\s+the\s+.{2,60}?\s+series(?:\s*\(#?\d+(?:\.\d+)?\))?"
                                 r"|(?:book|volume|vol\.?|part)\s*\d+(?:\.\d+)?\s+(?:of|in)\s+(?:the\s+)?.{2,60}?)")
# F472 (main-library dry run 2026-12-03): a series-label-shaped subtitle whose head is a real subtitle - an edition note in front
# ('(20th Anniversary Edition), The Thrawn Trilogy, Book 1') or a descriptive phrase ('An Illustrated History of the Targaryen Dynasty,
# Volume One', 'The Epic Novel of the Founding of Hong Kong: The Asian Saga, Book 2'); series names ('Chronicles of an Imperial Legionary
# Officer', 'The Chronicles of Thomas Covenant the Unbeliever', 'An Accidental Alchemist Mystery') are no such phrase
RE_EDITION_HEAD = re.compile(r"(?i)^\(\s*[^()]*\b(?:edition|anniversary)\b[^()]*\)")
# (review: a bare 'A Novel of the Dresden Files, Book 15' is a series label - 'novel' needs a describing word before it: 'The Epic Novel of')
RE_DESC_HEAD = re.compile(r"(?i)^(?:an?|the)\s+(?:(?:[\w'\u2019-]+\s+){1,3}novel|(?:[\w'\u2019-]+\s+){0,3}?(?:history|story|account|biography|memoir|guide|companion|retelling))\s+of\s+\S")


def label_subtitle_keep(sub):
    """F472: what a series-label-shaped subtitle keeps - None = only a label (it goes), else the real subtitle: the whole text for an
    edition note or a descriptive phrase before ', Volume One', only the phrase before ': <label>' ('The Epic Novel of the Founding of Hong
    Kong')."""
    s = str(sub or '').strip()
    if not s: return None
    if RE_EDITION_HEAD.match(s): return s
    head = re.split(r"(?i),\s*(?:book|volume|vol\.?|part|band|teil)\s*[\w.]+\s*$", s)[0].strip()
    if not RE_DESC_HEAD.match(head): return None
    first = re.split(r'\s*:\s+', head, maxsplit=1)
    return first[0].strip() if len(first) == 2 and RE_DESC_HEAD.match(first[0]) else s

def journal_last(key, field):
    """Our last real write of this field (changes.jsonl; undone writes don't count). Read once per run."""
    with IO_LOCK:
        if not _JOURNAL_LAST:
            _JOURNAL_LAST['_'] = True
            try:
                for line in open(CHANGES_FILE, encoding='utf-8', errors='replace'):  # F543 (round 78): a torn multi-byte char skips one line only
                    try: e = json.loads(line)
                    except ValueError: continue
                    if not isinstance(e, dict) or e.get('dry_run'): continue  # F543
                    if e.get('ts') and e.get('key') and e['ts'] > _OWN_TS.get(e['key'], ''): _OWN_TS[e['key']] = e['ts']
                    if e.get('field') not in ('description', 'cover', 'tags') and f"{e.get('run')}|{e.get('item')}|{e.get('field')}|{e.get('ts')}" in _undone_ids():
                        _UNDONE_VAL.setdefault((e.get('key'), e['field']), set()).add(listing_value(e['field'], e.get('new')))
                    if e.get('field') in ('description', 'chapters') and f"{e.get('run')}|{e.get('item')}|{e.get('field')}|{e.get('ts')}" in _undone_ids():
                        # F236 (parallel review round 3): an undone description text / chapter list was written again by the next run
                        _UNDONE_VAL.setdefault((e.get('key'), e['field'] + '_v'), set()).add(_undo_sig(e['field'], e.get('new')))
                    if e.get('field') == 'tags' and f"{e.get('run')}|{e.get('item')}|{e.get('field')}|{e.get('ts')}" in _undone_ids():
                        _UNDONE_TAGS.setdefault(e.get('key'), set()).update(str(t).lower() for t in set(e.get('new') or []) - set(e.get('old') or []))
                    if e.get('field') == 'description':  # did our last description write carry a rating block? (block_lost)
                        _BLOCK_KEYS[e.get('key')] = bool(RE_RATING_BLOCK.search(str(e.get('new') or ''))) and 'undo' not in str(e.get('source') or '')  # F285
                    if e.get('field') not in REAPPLY_FIELDS + ('asin', 'genres', 'chapters'): continue  # genres / chapters: who decided them last (F59)
                    if 'undo' in str(e.get('source') or ''): _JOURNAL_LAST.pop((e.get('key'), e['field']), None); continue
                    if f"{e.get('run')}|{e.get('item')}|{e.get('field')}|{e.get('ts')}" in _undone_ids(): continue  # F226: an undone write does not count
                    _JOURNAL_LAST[(e.get('key'), e['field'])] = e
            except OSError: pass
        return _JOURNAL_LAST.get((key, field))

def reapply_reverted(item, iid, key, title, meta, tags):
    """A field we set (group confirmation, your review decision, a cleaned title) shows exactly its value from BEFORE our change again
    (ABS rescan with an old metadata.json): write our value again - no lock_<field>, the ASIN is still the one we had, and the source
    is not one the normal rules redo anyway (series merge / author normalization run again at the end)."""
    done = {}
    for field in item.get('_reapply') or ():
        e = journal_last(key, field)
        src = str((e or {}).get('source') or '')
        if not e or f'lock_{field}' in tags or not (src == 'group_confirm' or src.startswith('applied:') or (field == 'title' and src == 'audible_meta')):
            with IO_LOCK:  # not written again: the current value is accepted (no re-check in every run)
                if (LAST_WRITTEN.get(key) or {}).get(field): LAST_WRITTEN[key][field]['ours'] = listing_value(field, meta.get(field))
            continue
        a_e = journal_last(key, 'asin')
        accept_ = lambda: (LAST_WRITTEN.get(key) or {}).get(field) and LAST_WRITTEN[key][field].__setitem__('ours', listing_value(field, meta.get(field)))
        if a_e and str(a_e.get('new') or '') != str(meta.get('asin') or ''):
            with IO_LOCK: accept_()  # F227 (parallel review round 3): the ASIN changed since - the normal rules decide; no re-check in every run
            continue
        logging.info(f"      -> ↩️ {field} is back at its value from before our change: '{listing_value(field, e.get('old'))}' -> '{listing_value(field, e.get('new'))}' written again ({src})")
        w_ = {}
        if abs_update(iid, key, title, {field: e.get('new')}, {field: meta.get(field)}, f'reapply:{src}', written=w_):
            done[field] = e.get('new')
        elif w_.get('_undone'):
            with IO_LOCK: accept_()  # F227/F258: refused because you undid it - accepted; an ABS error is retried next run
    return done

def watch_changes(key, item):
    """Change monitoring (1 listing request per run): a field we wrote now shows its OLD value again (ABS rescan restored a file
    name title, ...) -> 'reverted' (the book is checked again and our value written again); a NEW value that is neither old nor ours
    -> the user changed it: respected for good (manual_fields.json, optional lock_<field> tag). ABS does not record WHO changed a field,
    so doubt counts as the user's change."""
    fp = LAST_WRITTEN.get(key)
    if not fp: return None
    reverted = False
    for field, e in list(fp.items()):
        cur = listing_value(field, listing_field(item, field))
        if field in ('authors', 'narrators', 'series') and listing_field(item, field) is None: continue  # listing without this field
        # list fields: ABS sorts the listing ('A #1, B #2'), we may have written another order -> compare as sets
        lst = (lambda s: ', '.join(sorted(str(s or '').split(', ')))) if field in ('authors', 'narrators', 'series') else (lambda s: s)
        if lst(cur) == lst(e.get('ours')): continue
        # user decision 2026-11-08: old value back OR any other value -> checked again; only lock_<field> tags protect a field.
        # 'ours' becomes the current value, so a value the script then accepts does not trigger a re-check in every run.
        reverted = True
        how = 'is back at its old value' if (e.get('old') and lst(cur) == lst(e.get('old'))) else 'was changed outside the script'
        if how != 'is back at its old value' or field not in REAPPLY_FIELDS:
            # log check 2026-11-16: also a value back at its OLD state (years / series reset by hand) - the re-check decides; if it keeps the
            # value, the same 15 books were 're-checked' in every run (only re-apply fields keep 'ours' for the write-again below)
            # F394 (round 31): noted on the item, taken over only when the book is really processed (one()) - set here at once, a
            # re-check that missed the batch (50 of 67) or an aborted run lost it for good (17 books of 2026-12-02 never came back)
            item.setdefault('_ours_now', {})[field] = cur
        else: item.setdefault('_reapply', []).append(field)
        logging.info(f"  ↩️ '{(item.get('media') or {}).get('metadata', {}).get('title')}': {field} {how} - checked again (lock_ tags protect a field)")
    return 'reverted' if reverted else None

def enabled_sources():
    return ['audible'] + (['hardcover'] if HARDCOVER_ENABLED else []) + (['goodreads'] if GOODREADS_ENABLED else [])

def sst_record(key, source, status, hits=None, aud_facts=None):
    """Remember what a source gave for this book (real runs only, like history). A long run of books without a result makes the
    breaker suspect the source: the check book decides whether it is broken (switched off, streak taken back) or fine."""
    outcome = 'found' if status == 'found' else SST.outcome_of(status, hits)
    with IO_LOCK:
        if source in SOURCE_DOWN: return
        suspect = bool(BREAKER and BREAKER.note(key, source, outcome, dict((SOURCE_STATE.get(key) or {}).get(source) or {}) or None))
    if suspect:  # canary outside the lock (network)
        bad = source_canaries(only=source) if source in ('audible', 'hardcover') else 'no check book for this source'
        with IO_LOCK:
            if source in SOURCE_DOWN: return
            if bad: source_down(source, BREAKER.trip(SOURCE_STATE if not DRY_RUN else {}, source, bad)); return
            BREAKER.clear(source)
        logging.info(f"        ℹ️ {source.capitalize()}: many books in a row without a result, but the check book is fine - carrying on")
    if DRY_RUN: return
    with IO_LOCK:
        e = SST.record(SOURCE_STATE, key, source, outcome)
        if aud_facts: SOURCE_STATE[key]['aud'] = SST.audible_facts(aud_facts)
    if e and e.get('st') == 'paused' and status != 'found':
        logging.info(f"        ⏸️ {source.capitalize()}: {e.get('why')} - paused for {refresh_for(key)} days")

CANARY_REUSE_MIN = float(os.getenv('CANARY_REUSE_MIN', 60) or 0)  # a passed source check is reused this long (0 = check every run)
SERIES_MEMBERS_FILE = os.path.join(SCRIPT_DIR, 'series_members.json')  # {host|series asin: {'ts', 'members'}}, 7 days

def series_members_full(host, sasin, cache):
    """Audible series list with number, title, release date and language of every volume (cached SERIES_LIST_DAYS). None = unknown."""
    ck = f"v2|{host}|{sasin}"
    c = cache.get(ck)
    try:
        if c and datetime.now(timezone.utc) - datetime.fromisoformat(c['ts']) < timedelta(days=SERIES_LIST_DAYS): return c['members']
    except (KeyError, ValueError): pass
    hdr = {"User-Agent": FIXED_USER_AGENT, "Accept": "application/json"}
    if (host, sasin) in _SERIES_REL_PREFETCH: rel = _SERIES_REL_PREFETCH.pop((host, sasin))  # I5: from the bulk request
    else:
        throttle('audible_api', host)
        try:
            r = requests.get(f"https://{host}/1.0/catalog/products/{sasin}", params={"response_groups": "relationships"}, headers=hdr, timeout=15)
            if r.status_code == 404: cache[ck] = {'ts': datetime.now(timezone.utc).isoformat(timespec='seconds'), 'members': []}; return []
            rel = (r.json().get('product') or {}).get('relationships') if r.status_code == 200 else None
        except (requests.RequestException, ValueError): rel = None
    if rel is None: return None
    kids = [(x['asin'], str(x.get('sequence') or '').strip()) for x in rel if x.get('relationship_to_product') == 'child' and x.get('asin')]
    info = {}
    for i in range(0, len(kids), 50):
        throttle('audible_api', host)
        try:
            r = requests.get(f"https://{host}/1.0/catalog/products", params={"asins": ",".join(a for a, _ in kids[i:i + 50]), "response_groups": "product_desc,product_attrs"},
                             headers=hdr, timeout=20)
            prods = (r.json().get('products') or []) if r.status_code == 200 else None
        except (requests.RequestException, ValueError): prods = None
        if prods is None: return None
        for p in prods: info[p.get('asin')] = p
    members = [{'asin': a, 'num': q, 'title': (info.get(a) or {}).get('title') or '', 'release': (info.get(a) or {}).get('release_date') or '',
                'language': map_language((info.get(a) or {}).get('language'))} for a, q in kids]
    cache[ck] = {'ts': datetime.now(timezone.utc).isoformat(timespec='seconds'), 'members': members}
    return members

_SERIES_REL_PREFETCH = {}  # (api host, series asin) -> relationships of the series product (I5, filled in bulk per run)


def prefetch_series_relationships(pairs, cache):
    """improvement 2026-12-01 (I5): the daily refresh asked every stale series list ONE request at a time (661 series, 0.5 s apart).
    Audible answers 50 series products per request with the same relationships; a product the bulk answer lacks is asked singly as before."""
    by_host = {}
    for h, sa in pairs:
        c = cache.get(f"v2|{h}|{sa}")
        try:
            if c and datetime.now(timezone.utc) - datetime.fromisoformat(c['ts']) < timedelta(days=SERIES_LIST_DAYS): continue
        except (KeyError, ValueError): pass
        by_host.setdefault(h, []).append(sa)
    hdr = {"User-Agent": FIXED_USER_AGENT, "Accept": "application/json"}
    for h, lst in by_host.items():
        lst = sorted(set(lst))
        for i in range(0, len(lst), 50):
            throttle('audible_api', h)
            try:
                r = requests.get(f"https://{h}/1.0/catalog/products", params={"asins": ",".join(lst[i:i + 50]), "response_groups": "relationships"}, headers=hdr, timeout=30)
                prods = (r.json().get('products') or []) if r.status_code == 200 else []
            except (requests.RequestException, ValueError): prods = []
            for p in prods:
                if p.get('asin') in lst[i:i + 50] and isinstance(p.get('relationships'), list): _SERIES_REL_PREFETCH[(h, p['asin'])] = p['relationships']


def missing_in_series_task():
    """User request 2026-11-09: missing volumes of the library's series (only real gaps, see missing_series.py) -> reports/missing_in_series.json."""
    from abs_series import series_key as _k, series_variant as _v
    cache = rw_json(SERIES_MEMBERS_FILE) or {}
    prev = rw_json(os.path.join(REPORT_DIR, 'missing_in_series.json')) or {}
    prev_rel = {m.get('asin') for x in prev.get('series') or [] for m in x.get('missing') or [] if not m.get('upcoming')}
    prev_up = {m.get('asin') for x in prev.get('series') or [] for m in x.get('missing') or [] if m.get('upcoming')}
    first_report = not prev.get('series')
    try: new_since = (datetime.strptime(prev.get('generated', '')[:10], '%Y-%m-%d') - timedelta(days=14)).strftime('%Y-%m-%d')
    except ValueError: new_since = None
    if not SERIES_BOOKS:  # series-only scan: the per-book part did not load the listing
        for lib in LIBRARY_IDS:
            try:
                load_series_names(lib)
                r_l = abs_session.get(f"{ABS_URL}/api/libraries/{lib}/items")
                if r_l.status_code == 404:  # F342: a library deleted in ABS (still in LIBRARY_IDS) is no failed listing (F232) - no error every run
                    logging.warning(f"Missing volumes: library {lib} does not exist in ABS - left out"); continue
                for it in r_l.json()['results']: note_listing_item(lib, it)
            except Exception as e: logging.warning(f"Missing volumes: library {lib} not loaded ({e})"); LISTING_FAILED.add(lib)
    if LISTING_FAILED:
        # F151: a report built without a library drops its gaps - and the calendar sync deletes their future release events
        logging.error(f"📚 Missing volumes not checked: library {', '.join(sorted(LISTING_FAILED))} could not be loaded in this run (report kept)"); return
    by_key = {}
    for t, asins in list(SERIES_ASINS.items()): by_key.setdefault(_k(t), set()).update(asins)
    hosts = {'German': ['api.audible.de'], 'English': ['api.audible.com', 'api.audible.co.uk']}
    out, asked, checked, kept_ = [], 0, [], 0
    NEW_ASINS_ = set()
    hid_ = rw_json(os.path.join(SCRIPT_DIR, 'missing_hidden.json'), track=False) or {}
    hidden_v_, hidden_s_ = set(hid_.get('volumes') or []), set(hid_.get('series') or [])  # F244
    # code loop 2026-12-01 (F165): a series whose Audible list could not be loaded THIS run (network / Audible error - not a 404) was
    # dropped from the report: its gaps vanished (calendar events deleted, back next run). Its last entry is kept instead
    prev_by = {(x.get('lib'), x.get('series')): x for x in prev.get('series') or [] if isinstance(x, dict)}
    prev_checked = set(prev.get('checked') or [])
    todo_ = sorted(SERIES_BOOKS.items())
    logging.info(f"📚 Missing volumes: checking {len(todo_)} series (Audible series lists are refreshed after {SERIES_LIST_DAYS:g} day(s))")
    # I5: the first candidate of every series in bulk (the one that answered before - same order as the loop below)
    first_ = []
    for (lib_p, _), books_p in todo_:
        langs_p = [b['lang'] for b in books_p if b.get('lang')]
        lang_p = max(set(langs_p), key=langs_p.count) if langs_p else None  # as in the loop below
        sas_p = by_key.get(_k(books_p[0]['name'])) or set()
        if not sas_p or lang_p not in hosts: continue
        c_p = [(h, sa) for h in hosts[lang_p] for sa in sorted(sas_p)]
        c_p.sort(key=lambda c: not (cache.get(f"v2|{c[0]}|{c[1]}") or {}).get('members'))
        first_.append(c_p[0])
    prefetch_series_relationships(first_, cache)
    for n_, ((lib, _), books) in enumerate(todo_, 1):
        if n_ % 100 == 0: logging.info(f"   … {n_}/{len(todo_)} series checked")  # 2026-11-16: the daily list refresh took 15 min without a line (looked stuck)
        name = books[0]['name']
        langs = [b['lang'] for b in books if b.get('lang')]
        lang = max(set(langs), key=langs.count) if langs else None
        sasins = by_key.get(_k(name)) or set()
        if not sasins or lang not in hosts or (BOOK_LANGUAGES and lang not in BOOK_LANGUAGES): continue
        members = None
        # user 2026-11-24 (library tasks slow): a series often has several ASINs and some are dead on Audible (an answer without a
        # series list - not cached, so asked again in EVERY run: 76 lookups, 1-3.5 min per quick run). The one that answered before is
        # asked first; the others only when it fails. Every series is still checked in every run, lists stay as fresh as before.
        cands = [(h, sa) for h in hosts[lang] for sa in sorted(sasins)]
        cands.sort(key=lambda c: not (cache.get(f"v2|{c[0]}|{c[1]}") or {}).get('members'))  # stable: the old order otherwise
        unknown_ = False
        # F336 (parallel review round 8): series names with the same key ('The Inheritance Cycle' / 'The Inheritance Trilogy', 'Die Zwerge
        # Saga' / 'Die Zwerge') pool their lists - a list sharing NO book with the library series is used only when no other one does
        lib_asins_ = {b.get('asin') for b in books if b.get('asin')}
        lib_titles_ = {MS.norm_title(b.get('title')) for b in books if b.get('title')}
        overlap_ = lambda m_: any(x.get('asin') in lib_asins_ or MS.norm_title(x.get('title')) in lib_titles_ for x in m_ or [])
        fallback_ = None
        for h, sa in cands:
            m = series_members_full(h, sa, cache); asked += 1
            if m and (overlap_(m) or len(cands) == 1): members, store = m, h.replace('api.', 'www.'); break
            if m and fallback_ is None: fallback_ = (m, h.replace('api.', 'www.'))
            unknown_ = unknown_ or m is None
        if not members and fallback_: members, store = fallback_
        if not members:
            if unknown_ and (old_ := prev_by.get((lib, name))):
                out.append(old_); kept_ += 1
            if unknown_ and name in prev_checked: checked.append(name)
            continue
        checked.append(name)  # Audible knows this series: the series page can show 'complete'
        miss = MS.compare(books, members, _v(name), lang, MISSING_NOVELLAS)
        # a volume the library has OUTSIDE this series (other series name, no series, other ASIN) is no gap: ASIN or title anywhere
        # F336 (parallel review round 8): the title must be held by a book of the SAME author - 'Crucible' (Awaken Online) hid Beastborne #4,
        # 'Champion' (Victor of Tucson) Legend #3: 12 real gaps
        auth_ = {b.get('author') for b in books if b.get('author')}
        # F340: only for a one-author series - shared worlds (Horus Heresy, Star Wars) have volumes by authors with no other tagged book
        miss = [m for m in miss if not ASIN_OWNERS.get(m.get('asin')) and not any(
            a_ in auth_ or len(auth_) != 1 for _, a_ in TITLE_OWNERS.get((lib, normalize_title_text(m.get('title') or '')), set()))]
        for m in miss:
            # 'new' = NEWLY RELEASED since the last report: announced there, or released after it (14 days slack for late listings).
            # Only on the list for the first time (a series checked for the first time, a better match rule) is no news (user 2026-11-09).
            if m['upcoming'] or first_report or m.get('asin') in prev_rel: continue
            if m.get('asin') in prev_up or (new_since and (m.get('release') or '')[:10] >= new_since):
                m['new'] = True
                if m.get('asin') not in hidden_v_ and f"{lib}|{name}" not in hidden_s_ and name not in hidden_s_:  # F244 / F287: the web UI stores 'lib|name'
                    if f"{name} #{m['num']}" not in NEW_VOLUMES and not (m.get('asin') and m['asin'] in NEW_ASINS_): NEW_VOLUMES.append(f"{name} #{m['num']}")  # F336: umbrella + sub-series once
                    if m.get('asin'): NEW_ASINS_.add(m['asin'])
        if miss: out.append({'lib': lib, 'series': name, 'author': books[0].get('author_name') or books[0].get('author'), 'language': lang, 'have': len(books), 'store': store, 'missing': miss})
    rw_json(SERIES_MEMBERS_FILE, cache)
    rw_json(os.path.join(REPORT_DIR, 'missing_in_series.json'), {'generated': datetime.now().strftime('%Y-%m-%d %H:%M'), 'series': out, 'checked': sorted(set(checked))})
    logging.info(f"📚 Missing volumes: {sum(len(x['missing']) for x in out)} in {len(out)} series (series lists checked: {asked})"
                 + (f" - {kept_} series kept from the last report (Audible list not loadable this run)" if kept_ else ''))

def source_down(source, why):
    """Switch a source off for the rest of the run (failed check / tripped breaker): no misses, no writes from it, alert in the summary."""
    SOURCE_DOWN[source] = why
    logging.error(f"🚨 {source.capitalize()} switched off for this run: {why}")
    if source == 'hardcover': HC_STATE['disabled'] = f"source check: {why}"
    elif source == 'goodreads': GR_STATE['blocked'] = True


def backfill_release_dates(fetch=None):
    """User 2026-11-19 (new releases refreshed sooner): books checked before the release date was remembered get it once, 50 per
    Audible request (product_attrs). Only while the option is on; real runs only. Returns how many books got a date."""
    if not NEW_RELEASE or DRY_RUN: return 0
    need = {}
    for key, book in SOURCE_STATE.items():
        aud = (book or {}).get('aud') if isinstance(book, dict) else None
        if aud and 'release' not in aud and aud.get('asin') and AUDIBLE_API_HOSTS.get(aud.get('domain') or 'www.audible.com'):
            need.setdefault(AUDIBLE_API_HOSTS[aud.get('domain') or 'www.audible.com'], {}).setdefault(aud['asin'], []).append(key)
    if not need: return 0

    def _fetch(host, asins):
        throttle('audible_api', host)
        try:
            r = requests.get(f"https://{host}/1.0/catalog/products", params={"asins": ",".join(asins), "response_groups": "product_attrs"},
                             headers={"User-Agent": FIXED_USER_AGENT, "Accept": "application/json"}, timeout=30)
            return {p.get('asin'): p.get('release_date') or p.get('issue_date') or '' for p in r.json().get('products') or []} if r.status_code == 200 else None
        except (requests.RequestException, ValueError): return None
    fetch = fetch or _fetch
    n = sum(len(keys) for by_asin in need.values() for keys in by_asin.values()); done = 0  # books (some share an ASIN)
    logging.info(f"📅 Release dates for 'refresh new releases sooner': looking up {n} book(s) on Audible (once)")
    for host, by_asin in need.items():
        asins = list(by_asin)
        for i in range(0, len(asins), 50):
            got = fetch(host, asins[i:i + 50])
            if got is None: continue  # no answer: asked again next run
            with IO_LOCK:
                for a in asins[i:i + 50]:
                    for key in by_asin[a]:
                        SOURCE_STATE[key]['aud']['release'] = str(got.get(a) or '')[:10]
                        done += bool(got.get(a))
    rw_json(SOURCE_STATE_FILE, SOURCE_STATE)
    logging.info(f"📅 Release dates: {done} of {n} book(s) have one now")
    return done

def source_canaries(only=None):
    """One known book per source must come back with every field the rules need (source_health.py). Before the per-book part
    (only=None: failed sources are switched off) and when the breaker suspects a source (only=<source>: returns the problem or '')."""
    if not SOURCE_CANARY or not USE_AUDIBLE_API: return '' if only else None
    # user 2026-11-24 (start of every quick run ~15 s): a check that PASSED less than CANARY_REUSE_MIN ago is reused before the
    # per-book part; a source that breaks during a run is still caught by the breaker (only=<source> always asks)
    ck_file, hc_on = os.path.join(SCRIPT_DIR, 'source_check.json'), bool(HARDCOVER_ENABLED and not HC_STATE['disabled'])
    if not only and CANARY_REUSE_MIN > 0 and not (recorder.RECORD_DIR or recorder.REPLAY_DIR):
        last = rw_json(ck_file) or {}
        try: age = (datetime.now(timezone.utc) - datetime.fromisoformat(last.get('ok_at'))).total_seconds() / 60
        except (TypeError, ValueError): age = None
        if age is not None and 0 <= age < CANARY_REUSE_MIN and last.get('hardcover') == hc_on:
            logging.info(f"Source check: all OK ({round(age)} min ago, reused for {CANARY_REUSE_MIN:g} min)")
            return None
    hc_search = (lambda q: hc_query("query($q:String!){ search(query:$q, query_type:\"Book\", per_page:8, page:1){ results } }", {'q': q})) \
        if HARDCOVER_ENABLED and not HC_STATE['disabled'] else None
    down = SH.run_canaries(get_audible_api, hc_search, log=logging.warning, only=only)
    # log check 2026-11-16: ONE answer without data (throttled after many searches) switched Hardcover off for the whole run;
    # log check 2026-11-17: ONE connection error to api.audible.com (18:05 run) switched Audible off -> 0 books. Asked again twice first.
    for src_ in ([x for x in ('audible', 'hardcover') if x in down] if not only else []):
        for wait_ in (15, 45):
            logging.info(f"{src_.capitalize()} check failed ({down[src_]}) - asking again in {wait_} s")
            time.sleep(wait_)
            if not SH.run_canaries(get_audible_api, hc_search if src_ == 'hardcover' else None, log=logging.warning, only=src_):
                down.pop(src_); logging.info(f"{src_.capitalize()} check OK on the retry"); break
    if only: return down.get(only, '')
    try:
        if not down and CANARY_REUSE_MIN > 0 and not (recorder.RECORD_DIR or recorder.REPLAY_DIR):
            rw_json(ck_file, {'ok_at': datetime.now(timezone.utc).isoformat(timespec='seconds'), 'hardcover': hc_on})
        elif down and os.path.exists(ck_file): os.remove(ck_file)
    except OSError: pass
    for s_, why in down.items(): source_down(s_, why)
    logging.info(f"Source check: {'all OK' if not down else 'PROBLEM - ' + '; '.join(f'{k}: {v}' for k, v in down.items())}")

def source_note(key, source):
    e = (SOURCE_STATE.get(key) or {}).get(source) or {}
    nxt = f"{SST.RETRY_HOURS} h" if e.get('st') == 'missing' else f"{refresh_for(key)} days"  # log check 2026-11-16: 'missing' waits RETRY_HOURS, not REFRESH_DAYS
    return f"{'found' if e.get('st') == 'found' else e.get('why') or e.get('st')} on {str(e.get('ts', ''))[:10]}, next check after {nxt}"

def hc_cache_entry(key, hc_data):
    """F522 (round 62): the cache entry for a Hardcover book - its stored genre votes ('gv') stay while the book is the same id (a
    rating-only pass dropped them: the next run's genre step lost the LitRPG / Fantasy votes for ~90 days)."""
    old = HC_CACHE.get(key) or {}
    e = {'id': hc_data['id'], 'slug': hc_data.get('slug')}
    if old.get('gv') and old.get('id') == hc_data['id']: e['gv'] = old['gv']
    return e

def rating_only_pass(item, key, idx, total):
    """Audible is fresh for this book, only some rating sources are due (user rule): no Audible request, no metadata change -
    just the missing ratings, added to the existing rating block. Returns True if a source was asked."""
    due = item['_rating_only']
    iid = item['id']
    r_ = abs_session.get(f"{ABS_URL}/api/items/{iid}", params={"expanded": 1})
    if r_.status_code == 404:  # F205 (parallel review round 2): a book deleted after the listing got a strike + an 'error' result
        logging.info(f"      -> 🗑️ Book is no longer in ABS - skipped")
        with IO_LOCK: RESULTS.pop(key, None)
        return False
    item_data = r_.json()
    from abs_series import expand_locks
    tags = expand_locks(item_tags(item_data))
    meta = item_data['media']['metadata']
    title = meta.get('title')
    if 'lock_all' in tags: stats['skipped'] += 1; return False
    authors = [a.get('name') if isinstance(a, dict) else a for a in meta.get('authors', [])]
    ov = OVERRIDES.get(key) or {}
    aud = (SOURCE_STATE.get(key) or {}).get('aud') or {}
    # F480 (round 40, 'Imaginary Friends' kept 'Confessions of an Imaginary Friend' after its wrong ASIN went): the stored product only
    # when it is still this book's ASIN, or the related edition of an 'other_edition' book
    if aud and str(aud.get('asin') or '') != str(meta.get('asin') or '') and (RESULTS.get(key) or {}).get('status') != 'other_edition': aud = {}
    ITEM_LOG.lines = []
    logging.info("-" * 50)
    logging.info(f"({idx+1}/{total}) {title} [ASIN: {meta.get('asin')}] [Only missing ratings: {', '.join(due)}]")
    stats['processed'] += 1; stats['rating_only'] += 1
    hc_data = gr_data = None
    hc_drop_ = gr_gone_ = False
    if 'hardcover' in due:
        targets = hc_target_titles(aud, title, title, meta.get('subtitle'))
        hc_data, hc_status = get_hardcover_data(key, targets, list(dict.fromkeys([*authors, *(aud.get('authors_raw') or [])])), meta.get('asin'), meta.get('isbn'),
                                                ov.get('hardcover'), use_cache=True, abs_series=[(x.get('name'), x.get('sequence')) for x in (meta.get('series') or [])], lang=meta.get('language'), abs_title=title)
        if hc_data and aud.get('title_raw'):  # the same cross-check as in a full pass, against the remembered Audible product
            cc_ok, cc_why = hc_audible_crosscheck(hc_data, aud)
            if cc_ok and hc_rejected(key, hc_data.get('url')): cc_ok, cc_why = False, 'you discarded this Hardcover book on the review list'  # F276
            if not cc_ok:
                logging.info(f"        ⚠️ Hardcover '{hc_data.get('title')}' does not look like Audible '{aud.get('title_raw')}' ({cc_why}): Hardcover ratings are NOT used (review list)")
                if not ('other number of the same series' in cc_why or 'other volume' in cc_why or 'discarded' in cc_why):  # F290: certain - no review question
                    add_review(key, title, 'hardcover', hc_data.get('url'), f"Hardcover book differs from the Audible product ({cc_why})")
                # F277 (parallel review round 5): the cache kept the wrong id and its old rating line came back; and the book counted as 'found'
                if HC_CACHE.get(key, {}).get('id') == hc_data.get('id') and not DRY_RUN: HC_CACHE.pop(key, None)
                hc_data, LOOKUP_HITS['hardcover'], hc_status, hc_drop_ = None, None, 'not_found', True
            else:
                logging.info(f"        ✓ Hardcover cross-check against Audible: {cc_why}")
                hc_learn_roles(hc_data)
        elif hc_data:  # nothing to cross-check against: not used
            logging.info("        ⚠️ No remembered Audible product to cross-check the Hardcover hit: not used (next full check)")
            hc_data, LOOKUP_HITS['hardcover'], hc_status = None, None, 'not_found'  # F277: not 'found' (no re-check for 90 days)
        if HARDCOVER_ENABLED: stats['hc_found' if hc_data else 'hc_missing'] += 1
        sst_record(key, 'hardcover', 'found' if hc_data else hc_status, LOOKUP_HITS['hardcover'])
        if hc_data and hc_data.get('id') and not DRY_RUN: HC_CACHE[key] = hc_cache_entry(key, hc_data)
    if 'goodreads' in due:
        hc_gids = (hc_data or {}).get('gr_ids') or (hc_fetch_gr_ids(hc_data['id']) if hc_data and hc_data.get('id') and not GR_STATE['blocked'] else [])
        GR_CTX['series'] = gr_book_series(meta, aud); GR_CTX['manual'] = ov.get('goodreads')  # F356
        gr_data, gr_status = get_goodreads_data(meta.get('isbn'), aud.get('title_raw') or title, authors, authors[0] if authors else "",
                                                ov.get('goodreads') or GR_CACHE.get(key), hc_gids)
        if not gr_data and gr_status not in ('deferred', 'blocked', 'disabled'): stats['gr_missing'] += 1
        sst_record(key, 'goodreads', gr_status, LOOKUP_HITS['goodreads'])
        if gr_data and gr_data.get('url') and not DRY_RUN: GR_CACHE[key] = gr_data['url']
        # F304 (parallel review round 6): 'not_found' also after a network error / used-up page budget - a cached link goes only when its page
        # was LOADED and is another book; a line without a cache after 2 real misses (F291)
        gr_gone_ = not gr_data and gr_status == 'not_found' and not ov.get('goodreads') and LOOKUP_HITS['goodreads'] is not None and (
            (bool(GR_CACHE.get(key)) and bool(GR_CTX.get('cache_rejected'))) or (not GR_CACHE.get(key) and int(((SOURCE_STATE.get(key) or {}).get('goodreads') or {}).get('misses', 0) or 0) >= 2))
        if gr_gone_ and not DRY_RUN:  # F274: the cached page no longer verifies (another volume): link and its old rating line go
            with IO_LOCK: GR_CACHE.pop(key, None)
    if (hc_data or gr_data or hc_drop_ or gr_gone_) and 'lock_description' not in tags:  # F305: a dropped line goes also without a new rating
        cur = meta.get('description') or ''
        fresh_ = {'Goodreads': gr_data, 'Hardcover': hc_data}
        old_ = parse_rating_block(cur)
        for src_ in [s_ for s_ in ('Goodreads', 'Hardcover') if rating_removed(key, s_)]: fresh_[src_] = None; old_.pop(src_, None)  # F237
        if locals().get('hc_drop_'): old_.pop('Hardcover', None)  # F277
        if locals().get('gr_gone_'): old_.pop('Goodreads', None)  # F274
        final = build_description(cur, fresh_, old_, cached_rating_urls(key, meta.get('asin')))  # Audible line stays as it is (F637: its link form follows RATING_LINKS)
        if normalize_desc(final) != normalize_desc(cur) and abs_update(iid, key, title, {'description': final}, meta, 'ratings'):
            logging.info(f"      -> ✅ {'WOULD UPDATE (DRY_RUN)' if DRY_RUN else 'SUCCESS'}: ratings block (+{', '.join(n for n, d in (('Goodreads', gr_data), ('Hardcover', hc_data)) if d)})")
            stats['success'] += 1
        else: logging.info("      -> ✅ Description already up to date")
    elif not (hc_data or gr_data): logging.info("      -> ℹ️ No new rating found")
    if r := RESULTS.get(key):
        if gr_data: r['goodreads'] = gr_data.get('url')
        if hc_data: r['hardcover'] = hc_data.get('url')
    if not DRY_RUN:
        with IO_LOCK: save_source_caches()  # I4: every SOURCE_SAVE_EVERY books + at the end of the run
    return True

GR_MODE_FILE = os.path.join(SCRIPT_DIR, 'goodreads_mode.json')  # background mode: today's count, pause after a block, last book
_GR_STOP = threading.Event()


def gr_next_due(skip=()):
    """The next book whose Goodreads rating is due: never asked first, then the oldest check. Only books the tool already
    knows (results.json) of the configured libraries; lock_all and other details are checked by rating_only_pass."""
    libs = set(LIBRARY_IDS)
    best = None
    for key in RESULTS:
        if key in skip or key.split('_', 1)[0] not in libs: continue
        if (RESULTS.get(key) or {}).get('status') == 'ignored': continue  # F229: lock_all - the mode picked it again and again (no Goodreads work at all)
        e = (SOURCE_STATE.get(key) or {}).get('goodreads')
        if not SST.is_due(e, refresh_for(key)): continue
        rank = (0 if not e else 1, (e or {}).get('ts') or '')
        if best is None or rank < best[0]: best = (rank, key)
    return best[1] if best else None


def _gr_sleep(seconds):
    """Sleeps, but wakes at once when the web UI stops the mode (a scan starts)."""
    _GR_STOP.wait(max(0.0, seconds))


def goodreads_background():
    """User 2026-11-18: Goodreads in its own mode, apart from the scans. One book, then GR_MODE_MINUTES pause; a block pauses
    the mode (GR_MODE_PAUSE_MIN, doubling up to 6 h; remembered in goodreads_mode.json, so a restart after a scan waits too).
    SIGTERM (the web UI starts a scan) ends it after the current book."""
    import signal
    global GR_MAX_COOLDOWNS
    GR_MAX_COOLDOWNS = 0  # a block ends the try at once; this loop does the waiting
    signal.signal(signal.SIGTERM, lambda *a: _GR_STOP.set())
    st = rw_json(GR_MODE_FILE) or {}
    logging.info(f"📖 Goodreads background mode: one book about every {GR_MODE_MINUTES:g} min, at most {GR_MODE_DAILY} a day"
                 + (" (DRY_RUN: nothing is written)" if DRY_RUN else ''))
    bad, written, first, announced = set(), 0, True, None
    while not _GR_STOP.is_set():
        now = datetime.now()
        if st.get('day') != now.date().isoformat(): st.update(day=now.date().isoformat(), today=0)
        pu = st.get('pause_until')
        if pu and datetime.fromisoformat(pu) > now:
            if pu != announced:  # a pause just started is already in the log (log_pause below): only a restart into one says it
                logging.info(f"⏸️ Goodreads background mode pauses until {pu[11:16]} (block)", extra={'now': True})
            announced = pu
            _gr_sleep((datetime.fromisoformat(pu) - now).total_seconds()); continue
        if st['today'] >= GR_MODE_DAILY:
            tomorrow = datetime.combine(now.date() + timedelta(days=1), datetime.min.time())
            logging.info(f"⏸️ Goodreads background mode: {GR_MODE_DAILY} books today - next ones tomorrow", extra={'now': True})
            _gr_sleep((tomorrow - now).total_seconds() + 60); continue
        if first:  # restarted (after a scan or a settings change): keep the pace from the last book
            first = False
            due = None
            try: due = datetime.fromisoformat(st['last_at']) + timedelta(minutes=GR_MODE_MINUTES) if st.get('last_at') else None
            except ValueError: pass
            if due and due > now:
                _gr_sleep((due - now).total_seconds()); continue
        key = gr_next_due(bad)
        if not key:
            logging.info("📖 Goodreads background mode: no book due - checking again in an hour", extra={'now': True})
            _gr_sleep(3600); continue
        lib, iid = key.split('_', 1)
        net_guard.book_start()
        scan_gate()  # never write while ABS scans the library
        GR_STATE.update(blocked=False, cooldowns=0, searches=0, pages=0, pages_blocked=False, cool_until=0)
        before, url_before = len(OUR_WRITTEN), (RESULTS.get(key) or {}).get('goodreads')
        try:
            # F339 (parallel review round 9): a pass that records nothing (lock_all, skipped) or a DRY_RUN (no state written) picked the
            # SAME book every cycle - the whole daily budget on one book. Each book once per process then
            if not rating_only_pass({'id': iid, '_lib': lib, '_rating_only': ['goodreads']}, key, st['today'], GR_MODE_DAILY) or DRY_RUN: bad.add(key)
        except Exception as e:  # e.g. the book is gone from ABS: not again in this process
            logging.warning(f"   Goodreads background mode: {key} skipped ({type(e).__name__}: {e})", extra={'now': True})
            bad.add(key)
        if GR_STATE['blocked']:
            n = int(st.get('blocks') or 0) + 1
            wait = min(GR_MODE_PAUSE_MIN * 60 * 2 ** (n - 1), 6 * 3600)
            st.update(blocks=n, pause_until=(datetime.now() + timedelta(seconds=wait)).isoformat(timespec='seconds'))
            log_pause(None, f"Goodreads blocks requests - background mode pauses ({n}. block in a row)", wait)
            announced = st['pause_until']
        else:
            st.update(blocks=0, pause_until=None, today=st['today'] + 1, last=key, last_at=datetime.now().isoformat(timespec='seconds'))
            if len(OUR_WRITTEN) > before:
                written += 1
                if written % 25 == 0: refresh_own_fingerprints()
        if (RESULTS.get(key) or {}).get('goodreads') != url_before:
            rw_json(RESULTS_FILE, RESULTS)  # at once, not only at the end: a hard container stop would lose it (coverage page)
        rw_json(GR_MODE_FILE, st)
        _gr_sleep(GR_MODE_MINUTES * 60 * random.uniform(0.8, 1.2))
    if written: refresh_own_fingerprints()
    rw_json(GR_MODE_FILE, st)
    logging.info(f"📖 Goodreads background mode stopped ({written} rating block(s) written in this session)")


def process_queue(work_queue, history, failed, recheck):
    total = len(work_queue)
    if HARDCOVER_ENABLED: hc_prefetch([f"{it['_lib']}_{it['id']}" for it in work_queue])
    if USE_AUDIBLE_API and 'audible' not in SOURCE_DOWN: aud_prefetch([it for it in work_queue if not it.get('_rating_only')])
    consecutive_rl = 0

    def one(idx, item):
        nonlocal consecutive_rl
        if stats['aborted_ratelimit'] or 'audible' in SOURCE_DOWN or net_guard.any_down(): return
        net_guard.book_start()
        lib_id = item['_lib']
        if (ours_now_ := item.pop('_ours_now', None)):  # F394: the re-check runs now - the listing value is the new reference (pop: not again in the 2nd pass)
            with IO_LOCK:
                for f_, v_ in ours_now_.items():
                    if isinstance((LAST_WRITTEN.get(f"{lib_id}_{item['id']}") or {}).get(f_), dict): LAST_WRITTEN[f"{lib_id}_{item['id']}"][f_]['ours'] = v_
        
        eta_str = eta_text(idx, total) if not LOG_ROUTER or WORKERS <= 1 else '…'  # parallel: the log router writes the real ETA when the book is finished
        
        search_penalty = False
        needs_sleep = False  # Only pause after items that actually hit Audible/Goodreads
        ITEM_LOG.lines = []
        # F365 (parallel review round 17): None until a counting API search really starts (search_audible_api) - a 0 before any search made
        # a book whose lookups only failed (API off / lock_asin) 'not on Audible' for 90 days
        LOOKUP_HITS['audible'] = -1  # -1 = not searched yet (None = a search got no answer: unknown)
        book_rl = 0  # F365: rate limits of THIS book (the shared counter was reset by every other worker's finished book)
        cover_job = None  # (iid, key, title, coverPath) once the book is read: its folder cover goes to /metadata after the book
        rl_abort_ = False  # F519

        while True: 
            try:
                iid, key = item['id'], f"{lib_id}_{item['id']}"
                abs_updates, th_ok_ = {}, []  # F365: per attempt (a retry after a rate limit reused the first attempt's plan)
                if item.get('_rating_only') and not ONLY_ITEMS:
                    needs_sleep = rating_only_pass(item, key, idx, total)
                    break
                r_item = abs_session.get(f"{ABS_URL}/api/items/{iid}", params={"expanded": 1})  # expanded: includes media.duration (also in single-book mode)
                if r_item.status_code == 404:  # deleted in ABS (single-book mode / a stale web UI entry): no error, it leaves the result list
                    logging.info(f"      -> 🗑️ Book is no longer in ABS - skipped")
                    with IO_LOCK: RESULTS.pop(key, None)
                    review_drop_missing([key])
                    break
                item_data = r_item.json()
                # NEW book (title/author/cover rules for messy file tags): never processed AND added to ABS in the last NEW_BOOK_DAYS -
                # a first run over a whole library (new install, new library) must not rewrite the user's curated titles (loop 2026-11-15)
                added_ = float(item_data.get('addedAt') or 0) / 1000
                recent_ = bool(added_) and time.time() - added_ <= NEW_BOOK_DAYS * 86400
                lib_ok_ = recent_ or NEW_RULES_LIBRARY  # rules of the library audit 2026-11-28 (see NEW_RULES_LIBRARY)
                new_book = recent_ and (key not in history or key in NEW_PENDING)
                # new-books test 2026-11-16: a new book whose first run found no ASIN was no 'new book' in the run that found it (history
                # entry): it stays new until its metadata were synced with a verified ASIN once
                if new_book:
                    with IO_LOCK: NEW_PENDING.add(key)
                from abs_series import expand_locks
                tags = expand_locks(item_tags(item_data))
                meta = item_data['media']['metadata']
                title = meta.get('title')
                # also for lock_cover / lock_all (spin-up chat 2026-11-19): the image stays byte for byte the same, only where ABS keeps it changes
                cover_job = (iid, key, title, (item_data.get('media') or {}).get('coverPath'))

                if 'lock_all' in tags:
                    logging.info(f"({idx+1}/{total}) 🔒 Skipping '{title}' (lock_all tag found)")
                    stats['skipped'] += 1
                    break

                asin, lang = meta.get('asin'), meta.get('language')
                authors = [a.get('name') if isinstance(a, dict) else a for a in meta.get('authors', [])]
                ov = OVERRIDES.get(key) or {}
                if DRY_RUN and isinstance(ov.get('test'), dict): ov = {**ov, **ov['test']}  # F238/F255: test values only in test runs
                asin_switched_ = False  # F515
                if ov.get('asin') and ov['asin'] != asin:
                    asin_switched_ = bool(asin)  # F515 (round 57): the old product's Audible line must not stay on the new ASIN
                    # Manual ASIN from the web UI: written to ABS and protected like lock_asin
                    logging.info(f"      -> ✋ Manual ASIN {ov['asin']} (was {asin})")
                    abs_update(iid, key, title, {'asin': ov['asin']}, {'asin': asin}, 'manual')
                    asin = ov['asin']
                if ov.get('asin'): tags = tags | {'lock_asin'}
                
                logging.info(f"-"*50)
                needs_sleep = True

                reason_str = " [Reason: 🛠️ Manual Update]" if item.get('_manual_trigger') else (" [Reason: 🔁 Re-check]" if item.get('_recheck') else "")
                if item.get('_recheck'): stats['recheck'] += 1
                if item.get('_manual_trigger'): stats['manual_retrigger'] += 1

                logging.info(f"({idx+1}/{total}) [ETA: {eta_str}] {title} [ASIN: {asin}]{reason_str} (Try {failed.get(key,0)+1}/{MAX_FAIL_ATTEMPTS})")
                stats['processed'] += 1
                if item.get('_reapply') and (done_ := reapply_reverted(item, iid, key, title, meta, tags)):
                    meta.update(done_); title = meta.get('title')
                if lib_ok_ and 'lock_title' not in tags and (fp_ := folder_prefix_title(title, item_data)):
                    # F412 (shadow test 2026-12-03): the folder's number prefix in the title ('08.5 - Amongst the Fallen', '01-09 - Sir Hereward and
                    # Mister Fitz') goes, without Audible; a RANGE is the number of the book's folder series when that has none ('1-9')
                    upd_fp_, ser_fp_ = {'title': fp_[0]}, None
                    if '-' in fp_[1] and 'lock_series' not in tags and meta.get('series'):
                        from abs_series import series_key as _skf
                        par_ = (str(item_data.get('relPath') or '').replace('\\', '/').rstrip('/').split('/')[-2:-1] or [''])[0]
                        tgt_ = [x for x in meta['series'] if not str(x.get('sequence') or '').strip()
                                and (_skf(x.get('name') or '') == _skf(par_) or len(meta['series']) == 1)]
                        if len(tgt_) == 1:
                            ser_fp_ = [{'name': x.get('name'), 'sequence': fp_[1] if x is tgt_[0] else x.get('sequence')} for x in meta['series']]
                            upd_fp_['series'] = ser_fp_
                    wr_fp_ = {}
                    if abs_update(iid, key, title, upd_fp_, meta, 'title_folder_prefix', written=wr_fp_) and (DRY_RUN or wr_fp_):
                        logging.info(f"      -> 🧹 Title: '{title}' -> '{fp_[0]}' (number prefix of the book folder){f'; series #{fp_[1]}' if ser_fp_ else ''}"
                                     f"{' (DRY_RUN, not saved)' if DRY_RUN else ''}")
                        if DRY_RUN or 'title' in wr_fp_: meta['title'] = title = fp_[0]  # review: only a title ABS really got
                        if ser_fp_ and (DRY_RUN or 'series' in wr_fp_): meta['series'] = ser_fp_
                messy = parse_messy_title(title, [s_.get('name') for s_ in (meta.get('series') or [])])  # a one-word series prefix counts when it IS the ABS series ('Heist 01 Heist')
                search_title = messy['title'] if messy else title
                if messy: logging.info(f"      -> 🧹 Messy title detected ({messy['kind']}), searching as '{search_title}'")
                st_j = strip_title_junk(search_title, keep_format=True)[0]  # '(ungekürzt)' / '(Unabridged)': the search handled them before
                if st_j and st_j != search_title and len(normalize_title_text(st_j)) >= 3:
                    logging.info(f"      -> 🧹 File-name junk in the title, searching as '{st_j}'")
                    search_title = st_j
                if not messy and authors and meta.get('series') and normalize_title_text(search_title) in {normalize_title_text(a_) for a_ in authors}:
                    # ABS title = author name (folder name): the real title is in the series field ('Jules Verne' / series '20.000 Meilen unter dem Meer')
                    logging.info(f"      -> 🧹 Title '{search_title}' is the author's name; searching with the series name '{meta['series'][0].get('name')}' instead")
                    search_title = meta['series'][0].get('name') or search_title
                asin_from_search = False
                narr_filled_ = False  # F203
                aud_rejected_ = False  # F185: this run decided the product behind the ASIN is another book / edition
                aud_other_book_ = False  # F360: per book (it stayed True for every later book of the worker)
                folder_fix = None  # set by folder_volume_conflict() below
                num_conflict = False  # set below: ABS and Audible title = the same series title with another number
                narr_override = None  # narrators from the book folder when ABS narrator + ASIN belong to another recording
                skip_meta = False
                rt_only_skip_ = False  # F625: metadata skipped ONLY because the runtime differs (same title / author / narrator)
                abs_dur = (item_data.get('media') or {}).get('duration') or (item.get('media') or {}).get('duration')
                from chapter_audio import duplicate_audio as _dupa
                if (dup_ := _dupa(item_data)):
                    # F168: ABS lists the same file twice - its duration is doubled; the runtime checks use each file once
                    seen_, abs_dur = set(), 0.0
                    for a_ in (item_data.get('media') or {}).get('audioFiles') or []:
                        k_ = a_.get('ino') or (a_.get('metadata') or {}).get('path')
                        if k_ in seen_ or a_.get('exclude'): continue
                        seen_.add(k_); abs_dur += float(a_.get('duration') or 0)
                    logging.info(f"      -> ⚠️ ABS lists the same audio file twice ({', '.join(dup_)}): length counted once ({format_time(abs_dur)}), review list")
                    add_review(key, title, 'duplicate_file', ', '.join(dup_), "ABS lists the same audio file twice (doubled length) - a known ABS scan "
                               "glitch after a folder move; the file itself is fine")
                if (tmp_dur := exclude_temp_tracks(iid, key, title, item_data)): abs_dur = tmp_dur
                nested_book_folders(key, title, item_data)
                src_due = set((SST.SOURCES if (item.get('_manual_trigger') or ONLY_ITEMS) else SST.due_sources(SOURCE_STATE, key, list(SST.SOURCES), REFRESH_DAYS, new_release=NEW_RELEASE)))
                src_due = {s_ for s_ in src_due if s_ == 'audible' or not rating_removed(key, s_)}  # F237

                asin_hint_note = None
                id_mark_ = id_desc_mark_ = False  # F496: per book
                if not asin and 'lock_asin' not in tags and isbn_bad_reason(meta.get('isbn')) == 'value is an ASIN, not an ISBN':
                    hint = re.sub(r'[\s-]', '', str(meta.get('isbn'))).upper()
                    hd = get_audible_data(hint, lang) if not (ASIN_OWNERS.get(hint, set()) - {key}) else None
                    if hd and hd.get('title_raw'):
                        hv, hwhy = asin_plausibility(search_title, authors, hd['title_raw'], hd.get('subtitle_raw'), hd.get('authors_raw'),
                                                     meta.get('narrators') or [], hd.get('narrators_raw'), abs_dur, hd.get('runtime_sec'))
                        _hl = map_language(((hd.get('meta_raw') or {}).get('language')) or '') if (hd.get('meta_raw') or {}).get('language') else None
                        if hv in ('ok', 'asin_ok_metadata_differs') and (volume_conflict(title, hd['title_raw'], hd.get('subtitle_raw'))
                                or title_number_conflict(title, meta.get('series'), hd['title_raw'])
                                or own_volume_conflict(title, hd['title_raw'], meta.get('series')) or (_hl and not book_lang_allowed(_hl))):
                            # F494 (round 47): another volume of the series (KonoSuba 2 vs 1) or a not-allowed language - never written
                            logging.info(f"      -> ℹ️ ISBN field holds {hint} = '{hd['title_raw']}': another volume / language of this book - ignored")
                        elif hv in ('ok', 'asin_ok_metadata_differs') and not runtime_mismatch(abs_dur, hd.get('runtime_sec')):
                            logging.info(f"      -> 💡 ASIN found in the ISBN field: {hint} = '{hd['title_raw']}' ({', '.join(hwhy)}, runtime ok)")
                            if abs_update(iid, key, title, {'asin': hint}, {'asin': None}, 'isbn_field_asin'):
                                logging.info(f"        💾 ASIN {'would be set (DRY_RUN)' if DRY_RUN else 'set in ABS'}.")
                                ASIN_OWNERS.setdefault(hint, set()).add(key); asin = hint  # F495 (round 47): only a written ASIN is used (F184)
                        else: logging.info(f"      -> ℹ️ ISBN field holds {hint} but it does not fit this book ({hv}, {', '.join(hwhy)}): ignored")
                    else: logging.info(f"      -> ℹ️ ISBN field holds {hint}, which is no Audible product: ignored")
                # User rule 2026-11-08: English books -> audible.com, German books -> audible.de FIRST (one request). An ASIN that is
                # not there makes the script search that store first; the other stores are asked only if that search finds nothing.
                pref_store = PREFERRED_STORE.get(map_language(lang)) if (lang and asin and USE_AUDIBLE_API) else None
                pref_miss, pref_res = False, None
                if pref_store:
                    pref_res = get_audible_api(asin, pref_store)
                    if isinstance(pref_res, dict):
                        logging.info(f"      -> Audible API: found on {pref_store}")
                    elif pref_res == 'missing' and 'lock_asin' not in tags:
                        pref_miss = True
                        logging.info(f"      -> Audible API: {asin} is not on {pref_store} (preferred store for {map_language(lang)} books): searching there first")
                aud_data = pref_res if isinstance(pref_res, dict) else (None if pref_miss else get_audible_data(asin, lang))

                if aud_data and aud_data.get('meta_raw'):
                    raw_lang = aud_data['meta_raw'].get('language')
                    if raw_lang: new_lang_detected = map_language(raw_lang)
                    else: new_lang_detected = None
                else: new_lang_detected = None
                
                should_search = False
                unreleased_ = False  # the ASIN is a re-release that is not out yet (no ratings)
                pref_exact_ = False  # store-preference search while the current ASIN IS this recording (runtime to 2 min)
                pref_cur_ = None  # the current ASIN's product from the other stores (pref_miss), fetched once
                check_lang = new_lang_detected if new_lang_detected else lang

                # Language check: ABS and Audible disagree -> who is right?
                lang_conflict, lang_target, strict_search, search_only = False, None, False, None
                abs_lang = map_language(lang) if lang and str(lang).strip().lower() not in ('und', 'undetermined', 'mul', 'zxx', 'unknown') and book_lang_allowed(lang) else None
                if aud_data and new_lang_detected and not book_lang_allowed(new_lang_detected):
                    # the product behind the ASIN is in a language the library does not have (Malice: the French recording): another edition
                    lang_conflict_pre = True
                    logging.info(f"      -> ⚠️ Audible product is {new_lang_detected}, not one of your book languages ({', '.join(BOOK_LANGUAGES)}): "
                                 f"searching the edition in your languages, nothing is taken from it")
                    new_lang_detected = None
                else: lang_conflict_pre = False
                if lang_conflict_pre:
                    lang_conflict, lang_target = True, abs_lang
                if aud_data and new_lang_detected and abs_lang and abs_lang != new_lang_detected:
                    verdict = language_verdict(search_title, meta.get('narrators') or [], aud_data, 'lock_language' in tags,
                                               [x.get('name') for x in (meta.get('series') or [])], abs_dur=abs_dur)  # F343
                    if verdict == 'unclear':
                        skip_meta = True
                        logging.info(f"      -> ⚠️ Language mismatch: ABS {abs_lang} vs Audible {new_lang_detected}, and no narrator/series to decide which is right. "
                                     f"Nothing is changed except the ratings.")
                    elif verdict == 'asin_wrong':
                        lang_conflict, lang_target = True, abs_lang
                        check_lang = abs_lang
                        logging.info(f"      -> ⚠️ Language mismatch: ABS {abs_lang} vs Audible {new_lang_detected} for '{aud_data.get('title_raw')}'. "
                                     f"{'Language is locked' if 'lock_language' in tags else 'Title/narrator point to another edition'}: searching the {abs_lang} edition...")
                    else:
                        logging.info(f"      -> ℹ️ Language mismatch: ABS {abs_lang} vs Audible {new_lang_detected}. Title and narrator/series match Audible: ABS language is corrected.")

                # Deterministic plausibility check (no LLM): does the product behind the ASIN look like this book at all?
                plaus, plaus_why = "ok", []
                asin_by_folder_title = False  # the ASIN was kept because the book folder names exactly Audible's title (Shadow and Bone)
                if asin and aud_data and aud_data.get("title_raw"):
                    plaus, plaus_why = asin_plausibility(search_title, authors, aud_data["title_raw"], aud_data.get("subtitle_raw"), aud_data.get("authors_raw"),
                                                         meta.get("narrators") or [], aud_data.get("narrators_raw"), abs_dur, aud_data.get("runtime_sec"))
                    if plaus == "wrong" and (fbt_ := folder_book_title(item_data)) and normalize_title_text(fbt_) != normalize_title_text(search_title) \
                            and normalize_title_text(fbt_) in {normalize_title_text(aud_data["title_raw"]), normalize_title_text(f"{aud_data['title_raw']}: {aud_data.get('subtitle_raw') or ''}")}:
                        # import 2026-11-28 ('Shadow and Bone' with the file-tag title 'Alina Starkov Trilogy', 30 min longer than Audible): the book
                        # folder names exactly Audible's title - the ABS title is what is off, not the ASIN; the folder title decides
                        plaus2_, why2_ = asin_plausibility(fbt_, authors, aud_data["title_raw"], aud_data.get("subtitle_raw"), aud_data.get("authors_raw"),
                                                           meta.get("narrators") or [], aud_data.get("narrators_raw"), abs_dur, aud_data.get("runtime_sec"))
                        if plaus2_ != "wrong":
                            logging.info(f"      -> ℹ️ ABS title '{search_title}' differs from Audible '{aud_data['title_raw']}', but the book folder names exactly that title: ASIN kept")
                            plaus, plaus_why = plaus2_, why2_ + ["folder title = Audible"]
                            asin_by_folder_title = True
                    if plaus == "asin_ok_metadata_differs":
                        logging.info(f"      -> ℹ️ ASIN is right (same narrator and runtime) but ABS title/authors differ from Audible '{aud_data.get('title_raw')}' ({', '.join(plaus_why)}): proposal in the review list")
                        add_review(key, title, "title", aud_data.get("title_raw"), "ASIN confirmed by runtime and narrator; ABS title/author differ", plaus_why,
                                   ctx={'iid': iid, 'cand_asin': asin, 'aud_title': aud_data.get('title_raw'), 'abs_series': [list(p) for p in _series_pairs(meta.get('series'))], 'tags': sorted(tags), 'lang': lang})
                folder_fix = folder_volume_conflict(item_data, key, title, meta) if 'lock_asin' not in tags else None
                if not folder_fix and not asin and 'lock_asin' not in tags and (tfix_ := tag_volume_conflict(item_data, title, meta)):
                    logging.info(f"      -> 🏷️ The audio file's own tags name '{tfix_['title']}', not '{title}': searching with the tag title (runtime must match to ±2 min)")
                    folder_fix = dict(tfix_, num=tfix_['num'] or next(iter(sorted(extract_volume(tfix_['title']))), None))
                if folder_fix and folder_fix.get('num') is None: folder_fix = None
                if folder_fix:
                    logging.info(f"      -> 📁 Title '{title}' is shared by several library books and the book folder names '{folder_fix['title']}' "
                                 f"(#{folder_fix['num']}): ABS holds another volume's data, searching with the folder title (runtime must match to ±2 min)")
                    search_title = folder_fix['title']
                    should_search, strict_search = True, True
                elif not asin:
                    logging.info("      -> ⚠️ No ASIN in ABS.")
                    should_search = True
                elif pref_miss:
                    should_search, strict_search, lang_target, search_only = True, True, map_language(lang), pref_store
                    # import 2026-11-28 (Stone and Sky): the ASIN exists only in another store and matches the file to 2 min (UK master) -
                    # the preferred-store edition must then match to 2 min too; one lookup, reused by the fallback below
                    pref_cur_ = get_audible_data(asin, lang, skip=(pref_store,)) if abs_dur else None
                    pref_exact_ = bool(pref_cur_ and pref_cur_.get('runtime_sec') and abs(abs_dur - pref_cur_['runtime_sec']) <= 120)
                elif aud_data is None:
                    logging.info("      -> ⚠️ ASIN not found in any marketplace.")
                    should_search, strict_search = True, True
                elif lang_conflict:
                    should_search = True
                elif plaus == "wrong":
                    logging.info(f"      -> ⛔ ASIN {asin} belongs to another book: Audible '{aud_data.get('title_raw')}' ({', '.join(plaus_why)}). Searching the right one...")
                    should_search = True  # not strict: ABS narrators of such a book were filled from the wrong product and must not veto the right one
                elif aud_data.get('title_raw') and volume_conflict(title, aud_data.get('title_raw'), aud_data.get('subtitle_raw')) and not same_recording(abs_dur, meta.get('narrators'), aud_data):
                    logging.info(f"      -> ⚠️ Volume mismatch: ABS '{title}' vs Audible '{aud_data.get('title_raw')}'. ASIN probably belongs to another volume, searching...")
                    should_search = True
                elif aud_data.get('title_raw') and (num_conflict := title_number_conflict(title, meta.get('series'), aud_data.get('title_raw'))):
                    logging.info(f"      -> ⚠️ Volume mismatch: ABS '{title}' (#{', '.join(sorted({str(x.get('sequence')) for x in meta.get('series') or [] if x.get('sequence')}))}) "
                                 f"vs Audible '{aud_data.get('title_raw')}' - same title with another number: the ASIN belongs to another volume, searching...")
                    should_search = True
                elif runtime_mismatch(abs_dur, aud_data.get('runtime_sec')):
                    logging.info(f"      -> ⚠️ Runtime mismatch: ABS {format_time(abs_dur)} vs Audible {format_time(aud_data['runtime_sec'])}. ASIN probably points to another edition, searching...")
                    should_search = True
                elif (((fnarr_ := folder_narrators(item_data)) or meta.get('narrators')) and aud_data.get('narrators_raw') and abs_dur and aud_data.get('runtime_sec')
                      and (abs(abs_dur - aud_data['runtime_sec']) > 600 or (fnarr_ and new_book)) and not ({_k_ for n in (fnarr_ or meta['narrators']) if n and (_k_ := name_key(n))}
                                                                              & {_k_ for n in aud_data['narrators_raw'] if n and (_k_ := name_key(n))})
                      and not any(same_person_name(n, a) for n in (fnarr_ or meta.get('narrators') or []) for a in authors)):
                    # the ASIN is ANOTHER RECORDING (Fool's Errand: James Langton 1518 min on .com, the file is Nick Taylor 1389 min = .co.uk):
                    # strict search for exactly this recording in every store; the current ASIN stays if there is none
                    logging.info(f"      -> ⚠️ ASIN is another recording (narrator {', '.join(aud_data['narrators_raw'][:2])}, runtime {abs(abs_dur - aud_data['runtime_sec']) // 60:.0f} min off): searching this recording...")
                    should_search, strict_search = True, True
                    if fnarr_: narr_override = fnarr_  # the folder names the recording's narrator (ABS narrator may have come with the wrong ASIN)
                elif int(aud_data.get('count', 0)) == 0 and aud_data.get('page_ok') and str((aud_data.get('meta_raw') or {}).get('releaseDate') or '')[:10] > datetime.now().strftime('%Y-%m-%d'):
                    # a re-release that is not out yet (Dune B0HQ4V4BGY, 2026-11-24, library 2026-11-09): the released edition has the ratings.
                    # Strict search: the same recording would replace the ASIN, else the other edition's ratings are used (nothing else changes)
                    logging.info(f"      -> 🆕 ASIN is not released yet ({aud_data['meta_raw']['releaseDate']}): looking for the released edition...")
                    should_search, strict_search, unreleased_ = True, True, True
                elif int(aud_data.get('count', 0)) == 0 and aud_data.get('page_ok'):
                    logging.info(f"      -> 🆕 Product page exists on {aud_data.get('domain')}, but no ratings yet. No replacement search, re-check in {NO_RATINGS_RECHECK_DAYS} days.")
                elif int(aud_data.get('count', 0)) == 0:
                    logging.info("      -> ⚠️ Found 0 Ratings.")
                    should_search, strict_search = True, True
                elif (pref := PREFERRED_STORE.get(map_language(check_lang))) and aud_data.get('domain') != pref:
                    logging.info(f"      -> ℹ️ ASIN is from {aud_data.get('domain')}, preferred store for {map_language(check_lang)} books is {pref}. "
                                 f"Looking for the same edition there (the current ASIN is kept if there is no exact match)...")
                    should_search, strict_search, lang_target, search_only = True, True, map_language(check_lang), pref
                    # import 2026-11-28 (Stone and Sky): the UK ASIN matched the file to 2 min, the .com edition differs by 11 min (other
                    # master) - 'same edition' then means the runtime to 2 min as well, not only inside the library tolerance
                    pref_exact_ = bool(abs_dur and aud_data.get('runtime_sec') and abs(abs_dur - aud_data['runtime_sec']) <= 120)

                if should_search and asin and 'lock_asin' in tags:
                    logging.info(f"      -> 🔒 ASIN search skipped (lock_asin), keeping {asin}")
                    should_search = False  # the checks below still skip metadata if Audible doesn't fit

                if should_search:
                    search_penalty = True 
                    found = None
                    # F390 (round 29): a book without language and without ASIN (no file tags) is searched in its first author's library
                    # language - for the SEARCH only (pre-deploy review: not as the ABS language for the other checks)
                    slang_ = lang or (author_language(lib_id, authors) if not asin else None)
                    if slang_ and not lang: logging.info(f"      -> 🌐 No language in ABS: searching as {slang_} (your other books of {authors[0]})")
                    target_is_german = str(check_lang or slang_).lower() in GERMAN_LANG_CODES
                    
                    if plaus == 'wrong' or num_conflict: pass  # F263: never the alternate listing of a product judged another book / volume
                    elif target_is_german:
                        if aud_data and aud_data.get('variant_asin_de'):
                             found = aud_data['variant_asin_de']
                             logging.info(f"        🔗 Found ASIN via HTML Link (hreflang='de-de'): {found}")
                    else:
                        if aud_data and aud_data.get('variant_asin_us'):
                             found = aud_data['variant_asin_us']
                             logging.info(f"        🔗 Found ASIN via HTML Link (hreflang='en-us'): {found}")

                    # F344 (parallel review round 10): the page's hreflang link was written UNCHECKED (no runtime / narrator / language test, the
                    # 'unconfirmed -> review' rule saw an empty LAST_MATCH) or, being the same ASIN, stopped the search - it is only a hint now:
                    # the search below decides (without the API nothing changes)
                    if found: logging.info(f"        ℹ️ hreflang link {found} not taken unchecked - searching"); found = None
                    LAST_MATCH.clear()
                    SEARCH_CTX.clear()
                    if not narr_override and (fn_ := folder_narrators(item_data)) and meta.get('narrators') and not (
                            {_k_ for n in fn_ if n and (_k_ := name_key(n))} & {_k_ for n in meta['narrators'] if n and (_k_ := name_key(n))}):
                        # folder and ABS name different narrators: search for the folder's recording, runtime to 2 min (Fool's Errand flip 2026-11-09)
                        narr_override = fn_; SEARCH_CTX_need_exact = True
                    else: SEARCH_CTX_need_exact = False
                    # F259 (parallel review round 4): without an ABS narrator the folder's '{Narrator}' was ignored - another recording was taken
                    search_narr = narr_override or ([] if plaus == "wrong" else (meta.get("narrators") or folder_narrators(item_data) or []))
                    SEARCH_CTX['dup_claim'] = bool(asin and (ASIN_OWNERS.get(asin, set()) - {key}))  # another ABS book has the same ASIN
                    SEARCH_CTX['pub'], SEARCH_CTX['year'] = meta.get('publisher'), meta.get('publishedYear')
                    SEARCH_CTX['key'] = key; SEARCH_CTX['has_asin'] = bool(asin)
                    if folder_fix or SEARCH_CTX_need_exact or pref_exact_: SEARCH_CTX['need_exact_rt'] = True
                    if pref_exact_: SEARCH_CTX['exact_why'] = 'the current ASIN is this exact recording'
                    SEARCH_CTX['want_vol'] = extract_volume(search_title)  # the volume we are looking for (twin check)
                    SEARCH_CTX['folder_num'] = folder_own_number(item_data)  # F414 / F415: the book folder's own number
                    if asin and aud_data and aud_data.get('title_raw'):
                        SEARCH_CTX.update({'old_title': aud_data['title_raw'], 'old_authors': ', '.join(aud_data.get('authors_raw') or [])})
                    srch_series = [dict(x, sequence=None) for x in (meta.get('series') or [])] if folder_fix else search_series(lib_id, meta.get("series"))  # ABS number belongs to another volume
                    if not found: found = find_missing_asin(search_title, authors, abs_dur, slang_, raw_title=None if folder_fix else title,
                                                            required_lang=lang_target, strict=strict_search and bool(asin),
                                                            only_domain=search_only, narrators=search_narr, abs_series=srch_series)
                    if not found and pref_miss:
                        logging.info(f"        ℹ️ No exact match on {pref_store}: asking the other stores for {asin} (fallback)")
                        aud_data = pref_cur_ if pref_cur_ is not None else get_audible_data(asin, lang, skip=(pref_store,))
                        wide, wide_strict = aud_data is None, True
                        if aud_data and aud_data.get('title_raw'):  # the same checks as for any found product
                            plaus, plaus_why = asin_plausibility(search_title, authors, aud_data['title_raw'], aud_data.get('subtitle_raw'), aud_data.get('authors_raw'),
                                                                 meta.get('narrators') or [], aud_data.get('narrators_raw'), abs_dur, aud_data.get('runtime_sec'))
                            if plaus == 'wrong':
                                logging.info(f"      -> ⛔ ASIN {asin} belongs to another book: Audible '{aud_data.get('title_raw')}' ({', '.join(plaus_why)}). Searching all stores...")
                                wide, wide_strict = True, False
                            elif runtime_mismatch(abs_dur, aud_data.get('runtime_sec')):
                                logging.info(f"      -> ⚠️ Runtime mismatch: ABS {format_time(abs_dur)} vs Audible {format_time(aud_data['runtime_sec'])}. Searching all stores...")
                                wide = True
                        if not wide:
                            search_only = aud_data.get('domain')  # the current ASIN stays (another store); no wider search
                            # the language check of the normal path, for the product found in the other store (Fractal Noise: ABS German,
                            # the file is Jennifer Hale's English recording = this ASIN on .com -> the ABS language is wrong, 2026-11-09)
                            fb_lang = map_language((aud_data.get('meta_raw') or {}).get('language'))
                            if fb_lang and abs_lang and fb_lang != abs_lang and book_lang_allowed(fb_lang) and 'lock_language' not in tags \
                                    and same_recording(abs_dur, meta.get('narrators'), aud_data):  # runtime 2 min + narrator: stronger than a (translated) title
                                new_lang_detected = fb_lang
                                logging.info(f"      -> ℹ️ Language mismatch: ABS {abs_lang} vs Audible {fb_lang}, same recording (runtime and narrator): ABS language is corrected.")
                            elif fb_lang and not book_lang_allowed(fb_lang):
                                # F401 (round 33): the other store's product is in a language the library does not have - the guards below
                                # take neither metadata nor ratings (the normal path's lang_conflict_pre; this fallback skipped the language block)
                                lang_conflict_pre, lang_conflict, lang_target = True, True, abs_lang
                                logging.info(f"      -> ⚠️ The product in the other store is {fb_lang}, not one of your book languages: nothing is taken from it")
                            elif fb_lang and abs_lang and fb_lang != abs_lang:
                                # F401: another language edition (an English book with the German edition's ASIN, only on .de) - judged like the
                                # normal path (language_verdict): 'asin_wrong' -> no metadata / cover of it, 'unclear' -> only ratings
                                verdict_fb_ = language_verdict(search_title, meta.get('narrators') or [], aud_data, 'lock_language' in tags,
                                                               [x.get('name') for x in (meta.get('series') or [])], abs_dur=abs_dur)
                                if verdict_fb_ == 'asin_wrong':
                                    lang_conflict, lang_target = True, abs_lang
                                    logging.info(f"      -> ⚠️ Language mismatch: ABS {abs_lang} vs Audible {fb_lang} ({aud_data.get('domain')}): another edition - no metadata from it")
                                elif verdict_fb_ == 'unclear':
                                    skip_meta = True
                                    logging.info(f"      -> ⚠️ Language mismatch: ABS {abs_lang} vs Audible {fb_lang}, nothing decides which is right: only the ratings")
                                elif 'lock_language' not in tags:  # title and narrator / series match Audible: the ABS language is wrong (like the normal path)
                                    new_lang_detected = fb_lang
                        else:
                            if aud_data is None: logging.info("      -> ⚠️ ASIN not found in any marketplace: searching all stores")
                            search_only, lang_target = None, None
                            LAST_MATCH.clear()
                            found = find_missing_asin(search_title, authors, abs_dur, slang_, raw_title=title, required_lang=None, strict=wide_strict,
                                                      only_domain=None, narrators=[] if plaus == 'wrong' else search_narr,
                                                      abs_series=search_series(lib_id, meta.get("series")))
                    weak_ = LAST_SEARCH.get('weak')
                    rel_main_ = LAST_SEARCH.get('related')  # F262: the main search's other-edition fallback (later searches reset it)
                    if not found and USE_AUDIBLE_API and meta.get('series') and abs_dur and not search_only and not folder_fix:
                        LAST_MATCH.clear()
                        found = find_missing_asin_via_series(search_title, authors, abs_dur, slang_, raw_title=title, required_lang=lang_target,
                                                             strict=strict_search and bool(asin), narrators=search_narr,
                                                             abs_series=search_series(lib_id, meta.get('series')))
                    
                    if not found and USE_AUDIBLE_API and abs_dur and not search_only and not folder_fix and 'lock_asin' not in tags \
                            and (ft_ := folder_book_title(item_data)) and normalize_title_text(ft_) != normalize_title_text(search_title):
                        # 2026-11-15: the ABS title from the file tags was only the series name ('Konosuba', 'Dogs of War') or messy ('Roots
                        # of Chaos, BK 0.5 - A Day of Fallen Night'); the book folder names the volume. Runtime must match to ±2 min.
                        # without a narrator the runtime must match to ±2 min; with one the narrator check vetoes other recordings
                        # (Bee Speaker: 3 narrators + author agree, the file is 5 min shorter)
                        logging.info(f"        🔎 Searching with the book folder's title '{ft_}'" + ('' if search_narr else ' (runtime must match to ±2 min)'))
                        LAST_MATCH.clear(); SEARCH_CTX['need_exact_rt'] = not search_narr
                        found = find_missing_asin(ft_, authors, abs_dur, slang_, raw_title=None, required_lang=lang_target, strict=strict_search and bool(asin),
                                                  only_domain=None, narrators=search_narr, abs_series=search_series(lib_id, meta.get('series')))
                    if not found and weak_ and weak_.get('series_ok') and 'lock_asin' not in tags and not (ASIN_OWNERS.get(weak_['asin'], set()) - {key}):
                        found = weak_['asin']
                        logging.info(f"        ✅ Taken: '{weak_['title']}' [{found}] - same author, narrator, runtime (±2 min), series and number; only the title differs")
                        LAST_MATCH.clear(); LAST_MATCH.update({'asin': found, 'confirmed': True, 'evidence': ['author', 'narrator', 'runtime', 'series-number'], 'title': weak_['title'],
                                                               'domain': weak_.get('domain'), 'runtime': weak_.get('runtime_sec'), 'narrators': weak_.get('narrators') or [],
                                                               'authors': weak_.get('authors') or [], 'pub_year': False, 'count': 0, 'lang': weak_.get('lang')})
                    if not found and weak_ and 'lock_asin' not in tags:
                        add_review(key, title, 'asin', weak_['asin'], f"runtime (to the minute) and narrator match '{weak_['title']}'; title similarity {weak_.get('title_score')}, author {'matches' if weak_.get('author_ok') else 'differs'} - not enough for an automatic change",
                                   ctx={'iid': iid, 'cand_asin': weak_['asin'], 'aud_title': weak_.get('title'), 'abs_series': [list(p) for p in _series_pairs(meta.get('series'))], 'tags': sorted(tags), 'lang': lang,
                                        'abs_asin': meta.get('asin'),  # F166: the ASIN ABS had (journal 'old' -> undo restores it)
                                        'cand': weak_.get('cand'), 'abs': {'title': title, 'authors': authors, 'narrators': meta.get('narrators') or [],
                                                                         'runtime_min': round((abs_dur or 0) / 60), 'series': [f"{x.get('name')} #{x.get('sequence')}" if x.get('sequence') else x.get('name') for x in (meta.get('series') or [])]}})
                    if found and found != asin and (ASIN_OWNERS.get(found, set()) - {key}):
                        logging.info(f"        ⛔ ASIN {found} already belongs to another book in the library/run: not assigned (needs a manual look)")
                        add_review(key, title, 'asin', found, 'ASIN already belongs to another book')
                        found = None
                    if found and found != asin and LAST_MATCH.get('asin') == found and not LAST_MATCH.get('confirmed'):
                        logging.info(f"        🧐 ASIN {found} ('{LAST_MATCH.get('title')}') has only weak evidence ({', '.join(LAST_MATCH.get('evidence') or [])}): "
                                     f"not written, added to the review list")
                        add_review(key, title, 'asin', found, 'weak evidence for an ASIN change', LAST_MATCH.get('evidence'))
                        stats['review'] = stats.get('review', 0) + 1
                        found = None
                    if found and found != asin and LAST_MATCH.get('asin') == found and 'lock_asin' not in tags:
                        tw = preferred_twin(lang_target or lang, key)  # same recording, better listing (preferred store / ABS publisher+year)
                        if tw:
                            logging.info(f"        🔁 Better listing of the same recording: {tw[0]} ({tw[1]})")
                            found = tw[0]
                    if found:
                        if found != asin:
                            logging.info(f"        ✨ NEW ASIN Found: {found}")
                            # F184 (parallel review 2026-12-02): a REFUSED write (an ASIN you undid before, an ABS error) still made the run use
                            # the rejected product - its cover, rating line and metadata were written. Only a written ASIN is used
                            if abs_update(iid, key, title, {'asin': found}, {'asin': asin}, 'asin_search'):
                                logging.info(f"        💾 ASIN {'would be updated (DRY_RUN)' if DRY_RUN else 'updated in ABS'}.")
                                with IO_LOCK: ASIN_OWNERS.setdefault(found, set()).add(key)  # (the old ASIN stays 'shared' for this run: that marks a
                                # wrongly duplicated ASIN for the other book's search - golden 'Reborn to Master the Blade' vol 3)
                                asin, stats['asin_found'] = found, stats['asin_found'] + 1
                                stats['asin_migrated'] += 1
                                asin_from_search = True
                                if lang_target: lang = lang_target
                                elif not target_is_german: lang = "English"
                                elif not lang: lang = slang_  # F390: the German product found by the German search
                                aud_data = get_audible_data(asin, lang)
                                if aud_data and aud_data.get('meta_raw'):
                                    raw_l = aud_data['meta_raw'].get('language')
                                    new_lang_detected = map_language(raw_l) if raw_l else None  # F488 (round 44): never the old edition's language
                            else: logging.info(f"        ⏭️ ASIN {found} not written - nothing is taken from that product in this run")
                        else:
                            logging.info(f"        ℹ️ Search returned same ASIN. Keeping fallback data.")
                            if folder_fix and LAST_MATCH.get('asin') == found and LAST_MATCH.get('confirmed'):
                                folder_fix['same'] = True  # the folder title found THIS ASIN again (runtime ±2 min): title/number from it below
                    elif search_only: logging.info(f"        ℹ️ No exact match on {pref_store if pref_miss else search_only}. Keeping {asin} from {aud_data.get('domain') if aud_data else '?'}.")
                    else: logging.info(f"        ℹ️ No replacement found. Keeping fallback data.")
                    # nothing taken from a product that is another book. NOT 'found != asin': asin is already the found one here - a
                    # replaced ASIN lost its Audible data, got a strike and a wrong review entry ('Secrets of the Deep', 2026-11-24)
                    if plaus == "wrong" and not asin_from_search:
                        add_review(key, title, "asin", asin, "ASIN belongs to another book and no safe replacement was found", plaus_why)
                        aud_data, skip_meta = None, True; aud_rejected_ = True; aud_other_book_ = True  # F358
                    if num_conflict and not asin_from_search and aud_data and title_number_conflict(title, meta.get('series'), aud_data.get('title_raw')):
                        logging.info(f"      -> ⏭️ No product of this volume found: nothing is taken from '{aud_data.get('title_raw')}' (another volume), ASIN stays for a manual look")
                        add_review(key, title, "asin", asin, f"ASIN belongs to another volume ('{aud_data.get('title_raw')}') and no safe replacement was found")
                        aud_data, skip_meta = None, True; aud_rejected_ = True; aud_other_book_ = True  # F358
                    rel = LAST_SEARCH.get('related') or locals().get('rel_main_')  # F262
                    if rel and not (max(title_similarity(search_title, rel.get('title_raw') or ''), title_similarity(title, rel.get('title_raw') or ''),
                                        search_match_score(title, rel.get('title_raw') or '', rel.get('subtitle_raw'))) >= 0.8
                                    and match_author(authors, ', '.join(rel.get('authors_raw') or []))):  # safety net: never the ratings of ANOTHER book
                        logging.warning(f"        ⛔ Other-edition candidate '{rel.get('title_raw')}' does not fit '{title}' (title/author): not used")
                        rel = None
                    if rel and not book_lang_allowed((rel.get('meta_raw') or {}).get('language')): rel = None
                    if found and found == asin and unreleased_ and rel and aud_data and int(aud_data.get('count', 0)) == 0 and rel.get('asin') != asin \
                            and narr_keys(rel.get('narrators_raw')) & narr_keys(aud_data.get('narrators_raw')):
                        # 2026-11-27 The Hanging Tree: the strict search confirmed the unreleased re-release (Tantor 2027) as THIS recording, so its
                        # metadata stays; the ratings come from the released edition with the same narrator (DAW 2017, 3266 ratings)
                        aud_data = dict(aud_data, **{k_: rel.get(k_) for k_ in ('count', 'overall', 'performance', 'story')}, ratings_from=rel.get('asin'),
                                        ratings_domain=rel.get('domain'))  # F637: the link goes to the product whose ratings are shown
                        logging.info(f"        📎 Ratings of the released edition [{rel.get('asin')}] on {rel.get('domain')} (same narrator, runtime "
                                     f"{format_time(rel.get('runtime_sec') or 0)} vs ABS {format_time(abs_dur or 0)}); metadata of {asin} (not released yet) as before")
                        stats['other_edition'] += 1
                    if not found and rel and not search_only and (not aud_data or int(aud_data.get('count', 0)) == 0 or lang_conflict_pre):
                        aud_data = dict(rel, related_edition=True)
                        skip_meta = True
                        logging.info(f"        📎 Using ratings of another edition: '{rel.get('title_raw')}' [{rel.get('asin')}] on {rel.get('domain')} "
                                     f"(runtime {format_time(rel.get('runtime_sec') or 0)} vs ABS {format_time(abs_dur or 0)}). ASIN and metadata are not changed.")
                        stats['other_edition'] += 1

                if lang_conflict_pre and aud_data and not aud_data.get('related_edition') and not book_lang_allowed((aud_data.get('meta_raw') or {}).get('language')):
                    aud_data, skip_meta = None, True; aud_rejected_ = True  # neither metadata nor ratings of a product in another language
                    logging.info(f"      -> ⏭️ No edition in your book languages found: nothing is taken from the {(asin or '')} product (ASIN stays as it is)")
                elif lang_conflict and aud_data and map_language((aud_data.get('meta_raw') or {}).get('language')) not in (None, lang_target):
                    skip_meta = True
                    logging.info(f"      -> ⏭️ Metadata sync skipped: no {lang_target} edition found, ASIN stays as it is. Only ratings are used.")
                elif aud_data and aud_data.get('title_raw') and volume_conflict(title, aud_data.get('title_raw'), aud_data.get('subtitle_raw')) and not same_recording(abs_dur, meta.get('narrators'), aud_data) \
                        and not asin_from_search and not (ov.get('identity') and ov.get('asin') == asin) and 'lock_asin' not in tags and not ov.get('asin'):  # F356  # identity: the user confirmed this ASIN for the file (ABS title = the other volume's)
                    # F354 (parallel review round 12): 'Only ratings are used' wrote ANOTHER volume's Audible rating ('Tanya the Evil, Vol. 1' got
                    # Vol. 14's 66 ratings, 2026-11-25) - like num_conflict: nothing of that product, the ASIN goes to the review list
                    logging.info(f"      -> ⏭️ Volume number still differs from Audible ('{aud_data.get('title_raw')}'): nothing is taken from this product (ASIN stays for a manual look)")
                    if not aud_data.get('related_edition'): add_review(key, title, "asin", asin, f"ASIN belongs to another volume ('{aud_data.get('title_raw')}') and no safe replacement was found")
                    aud_other_book_ = not aud_data.get('related_edition')  # F358: only our own ASIN is wrong
                    aud_data, skip_meta = None, True; aud_rejected_ = True
                elif aud_data and runtime_mismatch(abs_dur, aud_data.get('runtime_sec')) and authors and aud_data.get('authors_raw') \
                        and match_author(authors, ', '.join(aud_data.get('authors_raw') or [])) is False and not aud_data.get('related_edition'):
                    # 2026-11-26 ('Imaginary Friends' by Terry Brooks, 52 min, had the ASIN of 'Confessions of an Imaginary Friend' by another
                    # author, 182 min - its Audible ratings stood in the description): another runtime AND another author = another book
                    logging.info(f"      -> ⛔ ASIN {asin} is another book: Audible '{aud_data.get('title_raw')}' by {', '.join(aud_data.get('authors_raw') or [])}, "
                                 f"runtime {format_time(aud_data['runtime_sec'])} vs ABS {format_time(abs_dur)}. Nothing is taken from it (ASIN stays for a manual look)")
                    add_review(key, title, "asin", asin, "ASIN belongs to another book (other author and runtime) and no safe replacement was found", plaus_why)
                    aud_data, skip_meta = None, True; aud_rejected_ = True; aud_other_book_ = True  # F358
                elif aud_data and runtime_mismatch(abs_dur, aud_data.get('runtime_sec')):
                    skip_meta = True
                    rt_only_skip_ = True  # F625
                    logging.info(f"      -> ⏭️ Metadata sync skipped: runtime still differs (ABS {format_time(abs_dur)} vs Audible {format_time(aud_data['runtime_sec'])}). Only ratings are used.")
                    rt_s_ = aud_data.get('runtime_sec')
                    if rt_s_ and abs_dur and abs_dur > 1.5 * rt_s_ and abs_dur - rt_s_ > 3600 and title_similarity(title, aud_data.get('title_raw') or '') >= 0.85 \
                            and not lang_conflict and not aud_data.get('related_edition'):
                        # audit 2026-11-28 ('The Great Cleric: Volume 5': 20 h file, Audible 6 h, no replacement): the too-long check below only ran
                        # with a metadata sync - a file that holds far more than its product goes on the review list here too
                        more_ = round((abs_dur - rt_s_) / 60)
                        logging.info(f"        ⚠️ The audio is {more_} min longer than Audible's edition ({round(rt_s_ / 60)} min): review list")
                        add_review(key, title, 'too_long', str(more_), f"the audio is {more_} min longer than Audible's edition of {round(rt_s_ / 60)} min - content twice, a collection or another edition?")

                # loop 2026-11-30 (F72): Audible's placeholder publisher ('ZZZ – Series Advisor Placeholder', Dragonsblood) is no publisher -
                # cleared, also when the book is not on Audible (no other step touches it then); Audible's real one may follow below
                if placeholder_publisher(meta.get('publisher')) and 'lock_publisher' not in tags:
                    logging.info(f"        🧹 Publisher '{meta.get('publisher')}' removed (an Audible placeholder entry, no publisher)")
                    if abs_update(iid, key, title, {'publisher': ''}, {'publisher': meta.get('publisher')}, 'publisher_placeholder'): meta['publisher'] = None

                # loop 2026-11-30 (F84): the subtitle cleaner (own series label, foreign text, marketing) also for books without a usable
                # Audible product ('Malice': no ASIN, 'Le Livre des Terres Bannies 1'; 'The Great Cleric 5': another edition, 'The Great
                # Cleric, Book 5') - those checks need no Audible data; the Audible branch below handles every other book
                if lib_ok_ and (not aud_data or not aud_data.get('meta_raw') or skip_meta) and meta.get('subtitle') \
                        and not ({'lock_subtitle', 'lock_title'} & set(tags)) and not file_tag_subtitle(item_data):
                    from abs_series import clean_series_label_subtitle as _csl0
                    s0_ = _csl0(meta.get('subtitle'), meta.get('series') or [], meta.get('language') or lang)
                    if RE_GENERIC_SUBTITLE.fullmatch((s0_ or '').strip()):
                        # F610 (field loop titles round 13): the kind-of-book drop ('A Novel', 'Roman', user 2026-11-28) also without a usable
                        # Audible product - only the Audible branch had it, so 'A Novel' stayed on a book whose product was skipped this run
                        s0_ = ''
                    if s0_ != meta.get('subtitle') and abs_update(iid, key, title, {'subtitle': s0_}, {'subtitle': meta.get('subtitle')}, 'subtitle_cleanup'):
                        logging.info(f"        🧹 Subtitle: '{meta.get('subtitle')}' -> '{s0_}' (series label / other language / marketing / kind of book; no Audible data needed)")
                        meta['subtitle'] = s0_

                ch_done_ = False  # chapters written in this run (the review entry 'no chapters' is then obsolete)
                ch_checked_ = ch_incomplete_ = False  # chapter/length checks ran / found the file incomplete (2026-11-26: stale 'incomplete' entries)
                ch_dup_ = dup_settled_ = False  # F638: audio twice in the file / the length check settled that it is not
                auth_wr_ = False  # the co-author step wrote the authors in this run (the order step then waits for the next run)
                co_late = None  # co-authors to add once Hardcover had its say on roles (see 'user 2026-11-24' below)
                nb_sub_ = False  # F416: the new-book title rule ran (verified recording) - an empty subtitle may come from Hardcover
                g_empty_ = False  # F464: the genre field was empty before this run's Audible genres
                if aud_data and aud_data.get('meta_raw') and not skip_meta:
                    md_raw = aud_data['meta_raw']
                    abs_updates = {}
                    log_updates = []

                    # Title fix: only for broken titles (messy pattern or ASIN found by search),
                    # and only if Audible's title confirms it is the same book.
                    aud_title, aud_sub = aud_data.get('title_raw'), aud_data.get('subtitle_raw')
                    # 'Camp Half-Blood Confidential (Percy Jackson and the Olympians)': the series belongs in the series field
                    if aud_title and (m := re.match(r'^(.+?)\s*\(([^()]+)\)\s*$', aud_title)):
                        aud_series_names = {(x.get('name') or '').strip().lower() for x in (md_raw.get('series') or [])}
                        if m.group(2).strip().lower() in aud_series_names: aud_title = m.group(1).strip()
                    if folder_fix and (asin_from_search or folder_fix.get('same')) and aud_title and abs_dur and aud_data.get('runtime_sec') and abs(abs_dur - aud_data['runtime_sec']) <= 120:
                        # the ABS title belongs to another volume (folder_volume_conflict) and the new ASIN is the same recording:
                        # Audible's title, or the folder title if Audible's is the same ambiguous one ('Mushoku Tensei')
                        new_t = aud_title if normalize_title_text(aud_title) != normalize_title_text(title) else folder_fix['title']
                        if 'lock_title' in tags: logging.info(f"        🔒 Title Update Skipped (Locked): '{new_t}'")
                        elif new_t != title:
                            abs_updates['title'] = new_t
                            log_updates.append(f"Title: '{title}' -> '{new_t}' (was another volume's title)")
                    elif aud_title and new_book and not lang_conflict and (verified_recording(abs_dur, meta.get('narrators'), authors, aud_data) or (
                            asin_from_search and narr_keys(meta.get('narrators')) & narr_keys(aud_data.get('narrators_raw'))
                            and abs_dur and aud_data.get('runtime_sec') and not runtime_mismatch(abs_dur, aud_data['runtime_sec']))
                            # import 2026-11-28 (Shadow and Bone, tag title 'Alina Starkov Trilogy', 30 min of extras): the folder names exactly
                            # Audible's title, same narrator, runtime within 10 % - the folder title is the book's title
                            or (asin_by_folder_title and narr_keys(meta.get('narrators')) & narr_keys(aud_data.get('narrators_raw'))
                                and abs_dur and aud_data.get('runtime_sec') and abs(abs_dur - aud_data['runtime_sec']) <= 0.10 * aud_data['runtime_sec'])):  # Bee Speaker: 3 narrators, file 5 min shorter
                        # user 2026-11-15: a NEW book's title comes from its file tags ('Book 20 - Volume 07 - Part 06 - Memory's Flame - The
                        # Wandering Inn Series', 'Crow's Fortune - Ramón de Ocampo', 'Zero Enigma'): the verified recording's Audible title.
                        # A format label goes ('(Unabridged)', '(Light Novel)'); a missing subtitle comes from Audible.
                        # (user 2026-11-15: title + subtitle glued came from ABS's own match, not wanted - Audible's split like the glued_subtitle rule)
                        fmt_ = lambda x: re.sub(r'(?i)\s*\((?:unabridged|ungek(?:ü|ue)rzt|light novel|novel)\)\s*$', '', x or '').strip()
                        # F639 (import check 2026-12-11): also a marketing parenthesis ('The Nickel Boys (Winner 2020 Pulitzer Prize for
                        # Fiction)') and the edition note 'A Christmas Carol: A Signature Performance by Tim Curry'
                        fmt0_ = fmt_
                        fmt_ = lambda x: title_edition_cut639(fmt0_(x)) if x else fmt0_(x)
                        cur_ = fmt_(title)
                        from abs_series import series_label as _sl
                        ser_ = meta.get('series') or []
                        same_lbl = _sl(cur_, ser_) and _sl(fmt_(aud_title), ser_) and _sl(cur_, ser_)[1] == _sl(fmt_(aud_title), ser_)[1]
                        # 'Defiance of the Fall 10' vs Audible 'Defiance of the Fall, Book 10': the series task chose the form, keep it
                        # F455 (shadow test 2026-12-03 P5): Audible's appended series label ('Sea of Swords: Legend of Drizzt: Paths of Darkness,
                        # Book 3') is no part of a new book's title
                        aud_ser_ = ser_ + _aud_series_list(md_raw.get('series'))
                        aud_nb_ = audible_title_label_cut(fmt_(aud_title), aud_ser_, cur_)
                        if aud_nb_ != fmt_(aud_title): logging.info(f"        ✂️ Audible's title '{aud_title}' without its series label: '{aud_nb_}'")
                        ser_ak_ = set().union(*[SERIES_AUTHORS.get((lib_id, str(x.get('name') or '').strip().lower()), set()) for x in ser_]) if ser_ else set()
                        if bp_ := brand_prefix_cut639(aud_nb_, authors, ser_ak_):
                            # F639 (import check 2026-12-11, user: one title form per series): 'Tom Clancy Chain of Command' by Marc Cameron ->
                            # 'Chain of Command' like 'Locked On' / 'Command Authority' - the franchise owner's name is no part of the title
                            logging.info(f"        ✂️ Audible's title '{aud_nb_}' without the franchise name in front: '{bp_}'")
                            aud_nb_ = bp_
                        # F639 (import check 2026-12-11): '[Cormoran Strike 08] - The Hallmarked Man' normalises to Audible's 'The Hallmarked Man'
                        # (brackets dropped) - the bracketed junk made it 'the same title' and it stayed
                        brj_ = not same_lbl and bracket_junk639(cur_, aud_nb_)
                        new_t = cur_ if same_lbl or (normalize_title_text(aud_nb_) == normalize_title_text(cur_) and not brj_) or not new_book_title_ok(cur_, aud_nb_, folder_book_title(item_data)) else aud_nb_
                        kp_ = series_prefix_title(new_t, cur_, aud_ser_) if new_t != cur_ else None
                        cur_c_ = cur_
                        if not kp_ and new_t != cur_ and (cur_c_ := audible_title_label_cut(cur_, aud_ser_)) != cur_:
                            # F525 (round 64, 'Divine Creation: Ultimate Level 1, Book 10' -> 'Ultimate Level 1: Divine Creation'): the current
                            # title still had its own series label glued on - compared without it
                            kp_ = series_prefix_title(new_t, cur_c_, aud_ser_)
                        if kp_ and series_prefix_siblings(lib_id, key, new_t, cur_c_, aud_ser_):
                            # F466: the series' other library volumes carry this prefix ('The Remaining: Trust') - Audible's form like theirs
                            logging.info(f"        ℹ️ Title '{new_t}': the other volumes of the series carry the series prefix too")
                            kp_ = kl_ = None
                        else: kl_ = label_title_keeps(cur_, fmt_(aud_title), aud_sub, aud_ser_) if new_t != cur_ and not kp_ else None
                        if kp_ or kl_:
                            # F460 (shadow test 2026-12-03 P6): Audible's series prefix ("Ajax's Ascension: The Baron") or a bare series label
                            # ('Dark Tower IV' + subtitle 'Wizard and Glass') is no new title - the series field holds it; the folder title
                            # stays (in Audible's punctuation when only folder characters differ: 'Fate of the Jedi - Omen')
                            logging.info(f"        ⏭️ Title kept: Audible's '{new_t}' only adds / is a series label of '{cur_}'")
                            new_t = (folder_title_spelling(title, kp_, None, item_data, ser_) if kp_ else None) or kl_ or cur_
                        if new_t != cur_: new_t = title_word_repair(new_t, cur_)  # F462: one word Audible cut short
                        if new_t != cur_ and (ar617_ := re.match(r'(?i)^(?:the|an?)\s+(.+)$', cur_)) and not re.match(r'(?i)^(?:the|an?)\s', new_t) \
                                and re.sub(r'[\W_]+', ' ', ar617_.group(1).lower()).strip() == re.sub(r'[\W_]+', ' ', new_t.lower()).strip():
                            # F617 (new-book path = loop rules): Audible's title only drops the current title's article and punctuation
                            # ('Sixth Realm Part 1' for The Ten Realms' 'The Sixth Realm, Part 1' - the series' form): no better title, kept
                            logging.info(f"        ⏭️ Title kept: Audible's '{new_t}' only drops the article of '{cur_}'")
                            new_t = cur_
                        if new_t != cur_ and title_drops_volume(cur_, new_t, aud_ser_):
                            # F454 (shadow test 2026-12-03 P5): 'Hell Mode - Volume 1' -> Audible's 'Hell Mode' (the bare series name) lost the volume
                            logging.info(f"        ⏭️ Title kept: Audible's '{new_t}' is only the series name, '{cur_}' has the volume number")
                            new_t = folder_series_spelling(cur_, _aud_series_list(md_raw.get('series'))) or cur_  # F461: like the sibling volumes
                        if new_t == cur_ and title_is_series_name(cur_, ser_, fmt_(aud_title), md_raw.get('series')):
                            new_t = fmt_(aud_title)  # audit 2026-11-28 ('Nevermoor' #1 = Audible 'Nevermoor: The Trials of Morrigan Crow'): only the series name
                        nb_sub_ = True
                        if new_t == cur_ and (f410_ := folder_title_spelling(title, aud_title, aud_sub, item_data, ser_)):
                            new_t = f410_  # F410 (shadow test): the folder spelling 'A Thousand Li - The Fourth Wall' takes Audible's punctuation
                        # new-books test 2026-11-16: the same title with file junk or in file-name case ('The Primal Hunter 3 [Audiobook] [2022]',
                        # 'GUARDS! GUARDS!', 'overlord_vol_3') - Audible's spelling
                        junk_ = strip_title_junk(cur_)[0] != cur_ or '_' in cur_ or (len(cur_) >= 6 and (cur_.isupper() or cur_.islower()))
                        if junk_ and not same_lbl and normalize_title_text(strip_title_junk(cur_)[0]) == normalize_title_text(fmt_(aud_title)): new_t = fmt_(aud_title)
                        if new_t and new_t != title:
                            if 'lock_title' in tags: logging.info(f"        🔒 Title Update Skipped (Locked): '{new_t}'")
                            else:
                                abs_updates['title'] = new_t
                                log_updates.append(f"Title: '{title}' -> '{new_t}' (new book, same recording on Audible)")
                        # F450 (shadow test 2026-12-03 P5): Audible's subtitle is checked against the folder series AND Audible's series of
                        # this recording ('Discworld, Book 4' on Mort in the folder series 'Death' is only a label)
                        nb_s_ = new_book_subtitle(aud_sub, meta.get('series') or [], md_raw.get('series'), meta.get('language') or lang, new_t or title)
                        if aud_sub and nb_s_ != aud_sub and not meta.get('subtitle'):
                            logging.info(f"        ⏭️ Audible's subtitle '{aud_sub}' {'cut to ' + repr(nb_s_) if nb_s_ else 'not taken'}: a series label (folder / Audible series)")
                        if nb_s_ and not meta.get('subtitle') and 'lock_subtitle' not in tags and 'lock_title' not in tags \
                                and normalize_title_text(nb_s_) != normalize_title_text(new_t or title) \
                                and not series_prefix_title(new_t or title, nb_s_, aud_ser_):  # F460: 'The Dark Tower I - The Gunslinger' holds it
                            abs_updates['subtitle'] = nb_s_
                            log_updates.append(f"Subtitle: '' -> '{nb_s_}' (new book)")
                    elif aud_title and aud_title != title and same_recording(abs_dur, meta.get('narrators'), aud_data) and (
                            re.sub(r'(?i)\s*\((?:unabridged|ungek(?:ü|ue)rzt)\)\s*$', '', title) == aud_title
                            # import check 2026-11-28 ('Invent Audiobook', Audible 'Invent'): the word 'Audiobook' / 'Hörbuch' from the file name
                            or lib_ok_ and re.sub(r'(?i)[\s\-–(\[]*\b(?:audio\s?book|h(?:ö|oe)rbuch)\b[)\]]?\s*$', '', title).strip() == aud_title
                            or re.sub(r'\b0+(\d)', r'\1', title) == re.sub(r'\b0+(\d)', r'\1', aud_title) and re.search(r'\b0\d', title) and not re.search(r'\b0\d', aud_title)):
                        # round 5 (2026-11-09): 'Witch King (Unabridged)', 'Ishura, Vol. 05: ...' - Audible's title of the same recording
                        if 'lock_title' in tags: logging.info(f"        🔒 Title Update Skipped (Locked): '{aud_title}'")
                        else:
                            abs_updates['title'] = aud_title
                            log_updates.append(f"Title: '{title}' -> '{aud_title}' (format label / zero-padded number)")
                    elif lib_ok_ and aud_title and aud_sub and re.search(r'\b0\d', title) and not re.search(r'\b0\d', f"{aud_title} {aud_sub}") \
                            and 'lock_title' not in tags and same_recording(abs_dur, meta.get('narrators'), aud_data) \
                            and normalize_title_text(re.sub(r'\b0+(\d)', r'\1', title)) == normalize_title_text(f"{aud_title}: {aud_sub}"):
                        # audit 2026-11-28 ('The Saga of Tanya the Evil, Vol. 04: Dabit Deus His Quoque Finem', Audible 'Vol. 4' + that subtitle):
                        # the same title without the zero-padding of the file name
                        # the subtitle field holds Audible's subtitle already (Tanya the Evil 8, audit 2026-11-28): Audible's title alone
                        abs_updates['title'] = aud_title if normalize_title_text(meta.get('subtitle') or '') == normalize_title_text(aud_sub) \
                            else re.sub(r'\b0+(\d)', r'\1', title)
                        log_updates.append(f"Title: '{title}' -> '{abs_updates['title']}' (zero-padded number)")
                    elif lib_ok_ and aud_title and 'lock_title' not in tags and (zp_ := re.search(r'(?i)\b(vol\.|volume|book|band)\s+(0\d+)\b', title)) \
                            and not re.search(r'\b0\d', f"{aud_title} {aud_sub or ''}") and re.search(rf'(?<![\d.]){int(zp_.group(2))}(?![\d.])', f"{aud_title} {aud_sub or ''}") \
                            and same_recording(abs_dur, meta.get('narrators'), aud_data):
                        # audit 2026-11-28 ('Ishura, Vol. 05: Grotesque Seeds Lay Dormant' / Audible 'Ishura, Vol. 5', 'Nowhere Stars, Vol. 03' / 'Nowhere
                        # Stars 3'): Audible writes the number without the zero-padding of the file name - only the number changes ('Shield Hero
                        # Volume 05' stays: Audible pads it too)
                        abs_updates['title'] = title[:zp_.start(2)] + str(int(zp_.group(2))) + title[zp_.end(2):]
                        log_updates.append(f"Title: '{title}' -> '{abs_updates['title']}' (zero-padded number)")
                    elif aud_title and same_recording(abs_dur, meta.get('narrators'), aud_data) and normalize_title_text(aud_title) != normalize_title_text(title) \
                            and any(re.fullmatch(r'(?i)\s*' + re.escape(str(s_.get('name') or '').strip()) + r'\s*#\s*\d+(?:\.\d+)?\s*', title)  # only the '#N' label: 'Beware of Chicken 2' IS the title (Audible adds marketing)
                                    or (normalize_title_text(title) == normalize_title_text(s_.get('name') or '') and normalize_title_text(aud_title).startswith(normalize_title_text(title) + ' ')
                                        and s_.get('sequence') and str(s_.get('sequence')) not in ('1', '1.0'))  # 'A Thousand Li' #12 = 'A Thousand Li: The Fourth Wall'
                                    for s_ in (meta.get('series') or []) if s_.get('name')):
                        # round 3 (2026-11-09): the title is only the series label ('The Dark Tower #1') - Audible's title of the same recording
                        if 'lock_title' in tags: logging.info(f"        🔒 Title Update Skipped (Locked): '{aud_title}'")
                        else:
                            abs_updates['title'] = aud_title
                            log_updates.append(f"Title: '{title}' -> '{aud_title}' (the title was only the series name and number)")
                    elif lib_ok_ and aud_title and 'lock_title' not in tags and re.fullmatch(r'(?i)' + re.escape(aud_title.strip()) + r'\s+series', title.strip()) \
                            and any(normalize_title_text(x.get('name') or '') == normalize_title_text(title) for x in (meta.get('series') or [])) \
                            and match_author(authors, ', '.join(aud_data.get('authors_raw') or [])) and not runtime_mismatch(abs_dur, aud_data.get('runtime_sec')):
                        # loop 2026-11-29 ('Benjamin Ashwood Series' #1 = Audible 'Benjamin Ashwood'): the title was the series' name with 'Series'
                        # (title_is_series_name cannot see it: 'series' is a noise word of normalize_title_text) - Audible's title
                        abs_updates['title'] = aud_title
                        log_updates.append(f"Title: '{title}' -> '{aud_title}' (the title was the series name '... Series')")
                    elif aud_title and 'lock_title' not in tags and title_is_series_name(title, meta.get('series'), aud_title, (aud_data.get('meta_raw') or {}).get('series')) \
                            and match_author(authors, ', '.join(aud_data.get('authors_raw') or [])) and not runtime_mismatch(abs_dur, aud_data.get('runtime_sec')):
                        # 2026-11-26 ('Ends of Magic' #4 = 'Anarchist', file tags held only the series name; runtime 8 min off, so no
                        # 'same recording'): the ABS title says nothing about the book - Audible's series AND number agree, so its title
                        abs_updates['title'] = aud_title
                        log_updates.append(f"Title: '{title}' -> '{aud_title}' (the title was only the series name; Audible's series and number agree)")
                    elif aud_title and same_recording(abs_dur, meta.get('narrators'), aud_data) and (head_ := series_tail_head(title, [s_.get('name') for s_ in (meta.get('series') or [])], aud_title)):
                        # round 1 (2026-11-09): the book's own series name appended to the title ('Hogfather: Discworld', 'Mark of the Crijik 4:
                        # The Burning Lake: Mark of the Crijik') - the title without it; Audible's own title when the rest is title + subtitle
                        new_t = aud_title if (aud_sub and glued_subtitle(head_, aud_sub, aud_title, aud_sub)) else head_
                        if 'lock_title' in tags: logging.info(f"        🔒 Title Update Skipped (Locked): '{new_t}'")
                        elif new_t != title:
                            abs_updates['title'] = new_t
                            log_updates.append(f"Title: '{title}' -> '{new_t}' (series name appended to the title)")
                            if aud_sub and not meta.get('subtitle') and 'lock_subtitle' not in tags and new_t == aud_title:
                                abs_updates['subtitle'] = aud_sub
                                log_updates.append(f"Subtitle: '' -> '{aud_sub}'")
                    elif aud_title and (glued := glued_subtitle(title, meta.get('subtitle'), aud_title, aud_sub, [s_.get('name') for s_ in (meta.get('series') or [])])):
                        # library 2026-11-09: the subtitle glued into the title ('Sojourn: Legend of Drizzt: Dark Elf Trilogy, Book 3' with that
                        # subtitle, 'Defiance of the Fall 4: A LitRPG Adventure: A LitRPG Adventure') - ABS title = Audible title + subtitle
                        # run 2026-11-15: Audible's own title can carry the subtitle too ('Defiance of the Fall 4: A LitRPG Adventure') - cut it once more
                        sub_ = aud_sub or meta.get('subtitle')
                        new_t = (re.sub(rf'\s*:\s*{re.escape(sub_.strip())}\s*$', '', aud_title, flags=re.I) or aud_title) if sub_ else aud_title
                        own_q_ = {str(s_.get('sequence')).strip() for s_ in (meta.get('series') or []) if s_.get('sequence')}
                        # only the series name would be left (no volume): 'Mushoku Tensei' of 'Mushoku Tensei: Jobless Reincarnation' #5;
                        # 'Dragon's Kin' (a real title) of 'Dragon's Kin: Dragonriders of Pern, Book 16' is fine
                        keeps_num = not (any(re.search(rf'(?<![\d.]){re.escape(q_)}(?![\d.])', title) and not re.search(rf'(?<![\d.]){re.escape(q_)}(?![\d.])', new_t) for q_ in own_q_)
                                         and any(normalize_title_text(s_.get('name') or '').startswith(normalize_title_text(new_t)) for s_ in (meta.get('series') or [])))
                        keeps_num = keeps_num or number_only_in_label(title, new_t, meta.get('series') or [])  # F635: 'Zone War: Zone War Series, Book 1'
                        if 'lock_title' in tags: logging.info(f"        🔒 Title Update Skipped (Locked): '{new_t}'")
                        elif not keeps_num:  # title loop 2026-11-15: 'Mushoku Tensei: Jobless Reincarnation, Vol. 5' -> 'Mushoku Tensei' loses the volume
                            logging.info(f"        ⏭️ Title kept: '{new_t}' would lose the volume number")
                        elif new_t != title:
                            abs_updates['title'] = new_t
                            log_updates.append(f"Title: '{title}' -> '{new_t}' (subtitle was glued into the title)")
                            if glued == 'subtitle' and 'lock_subtitle' not in tags:
                                abs_updates['subtitle'] = aud_sub
                                log_updates.append(f"Subtitle: '{meta.get('subtitle') or ''}' -> '{aud_sub}'")
                    elif aud_title and aud_title != title and messy:  # only broken titles are replaced
                        candidates = [search_title]
                        if messy and messy.get('subtitle'): candidates.append(f"{messy['title']}: {messy['subtitle']}")
                        confirmed = asin_from_search or any(title_similarity(c, aud_title) >= 0.8 for c in candidates)
                        if 'lock_title' in tags: logging.info(f"        🔒 Title Update Skipped (Locked): '{aud_title}'")
                        elif confirmed:
                            abs_updates['title'] = aud_title
                            log_updates.append(f"Title: '{title}' -> '{aud_title}'")
                            if aud_sub and not meta.get('subtitle'):
                                abs_updates['subtitle'] = aud_sub
                                log_updates.append(f"Subtitle: -> '{aud_sub}'")
                    elif lib_ok_ and aud_title and not lang_conflict and (f410_ := folder_title_spelling(title, aud_title, aud_sub, item_data, meta.get('series') or [])) \
                            and verified_recording(abs_dur, meta.get('narrators'), authors, aud_data):
                        # F410 (shadow test 2026-12-03): the title is the book folder's ('How Do You Live', 'Tor.com - Selected Original Fiction'),
                        # Audible's title of the same recording has the same words - its punctuation (':', '?', '.')
                        if 'lock_title' in tags: logging.info(f"        🔒 Title Update Skipped (Locked): '{f410_}'")
                        else:
                            abs_updates['title'] = f410_
                            log_updates.append(f"Title: '{title}' -> '{f410_}' (folder spelling, Audible's punctuation)")

                    fl_t = re.sub(r'(?i)\s*\((?:unabridged|ungek(?:ü|ue)rzt|light novel)\)\s*$', '', title).strip()  # user 2026-11-15: '(Light Novel)' too
                    if 'title' not in abs_updates and fl_t and fl_t != title:
                        # '(Unabridged)' is a format label, never part of a title - also when the ASIN is another recording (Witch King, loop 2026-11-15)
                        if 'lock_title' in tags: logging.info(f"        🔒 Title Update Skipped (Locked): '{fl_t}'")
                        else:
                            abs_updates['title'] = fl_t
                            log_updates.append(f"Title: '{title}' -> '{fl_t}' (format label)")
                    from abs_series import foreign_for_book as _ffs
                    if meta.get('subtitle') and 'lock_title' not in tags and 'subtitle' not in abs_updates and _ffs(meta['subtitle'], meta.get('language') or lang) \
                            and not (aud_sub and normalize_title_text(aud_sub) == normalize_title_text(meta['subtitle'])):
                        # round 10: 'Le Livre des Terres Bannies 1' on the English Malice - a subtitle of a foreign edition
                        abs_updates['subtitle'] = aud_sub if (aud_sub and same_recording(abs_dur, meta.get('narrators'), aud_data)) else ''
                        log_updates.append(f"Subtitle: '{meta['subtitle']}' -> '{abs_updates['subtitle']}' (subtitle of a foreign edition)")
                    # round 9 (2026-11-10): subtitle = title ('Catching Fire' / 'Catching Fire') or an edition label ('Library Edition'):
                    # Audible's subtitle of the same recording, else none; ' - Library Edition' at the end of a title goes
                    if 'lock_title' not in tags and same_recording(abs_dur, meta.get('narrators'), aud_data):
                        cur_t, cur_s = abs_updates.get('title', title), abs_updates.get('subtitle', meta.get('subtitle')) or ''
                        new_t = re.sub(r'(?i)\s*[-–:]\s*library edition\s*$', '', cur_t).strip()
                        new_s = re.sub(r'(?i)\s*[-–:]?\s*library edition\s*$', '', cur_s).strip()
                        plain_ = lambda x: re.sub(r'[\W_]+', '', (x or '').lower())  # strict: 'X, Book 6' is NOT the title 'X 6'
                        if new_s and plain_(new_s) == plain_(new_t): new_s = ''
                        if not new_s and cur_s and aud_sub and plain_(aud_sub) != plain_(new_t): new_s = aud_sub
                        if new_t != cur_t and new_t:
                            abs_updates['title'] = new_t; log_updates.append(f"Title: '{cur_t}' -> '{new_t}' (edition label)")
                        if new_s != cur_s and cur_s:
                            abs_updates['subtitle'] = new_s; log_updates.append(f"Subtitle: '{cur_s}' -> '{new_s}' (was the title / an edition label)")
                    from abs_series import _same_series_name as _ssn
                    ser_now = abs_updates.get('series') or meta.get('series') or []
                    if not any(str((x_ or {}).get('sequence') or '').strip() for x_ in ser_now):
                        # F382 (review round 27): a new import has only the folder's series, often without a number ('New Realm Online',
                        # 'Forgotten Realms: Anthologies'); the subtitle rules here judge with Audible's numbered series of this recording too
                        # (Re-Roll kept 'A LitRPG Adventure' in the title) - but ONLY where ABS has no series or the SAME series without a number:
                        # ABS's series are curated and a different Audible series is not taken (pre-deploy review: Gene Wolfe 'Solar Cycle' would
                        # have lost its only 'Book of the Long Sun, Book 1')
                        ser_now = list(ser_now) + [{'name': (x_.get('name') or '').strip(), 'sequence': str(x_.get('part') or '').strip()}
                                                   for x_ in (md_raw.get('series') or []) if (x_.get('name') or '').strip() and str(x_.get('part') or '').strip()
                                                   and (not ser_now or any(_ssn((x_.get('name') or '').strip(), (y_ or {}).get('name') or '') for y_ in ser_now))]
                    own_nums = set()
                    for x_ in ser_now:
                        try: own_nums.add(float(str(x_.get('sequence')).strip()))
                        except (TypeError, ValueError): pass
                    vol_nums = lambda t: [float(n) for n in re.findall(r'(?i)(?:\b(?:book|vol\.?|volume|band|teil|part)|#)\s*(\d+(?:\.\d+)?)\b', t or '')]
                    cur_s = abs_updates.get('subtitle', meta.get('subtitle')) or ''
                    from abs_series import clean_series_label_subtitle as _csl587
                    if cur_s and own_nums and (bad_n := vol_nums(cur_s)) and not (set(bad_n) & own_nums) and not ({'lock_subtitle', 'lock_title'} & set(tags)) \
                            and normalize_title_text(cur_s) != normalize_title_text(aud_sub or '') and same_recording(abs_dur, meta.get('narrators'), aud_data) \
                            and normalize_title_text(cur_s) != normalize_title_text(_csl587(aud_sub or '', abs_updates.get('series') or meta.get('series') or [], meta.get('language') or lang)) \
                            and not (lib_ok_ and normalize_title_text(cur_s) == normalize_title_text(subseries_label594(
                                lib_id, key, ser_now, abs_updates.get('title', title) or '', aud_title, aud_sub, md_raw.get('series')) or '')):
                        # F594 (confirmation round 8): nor when it is the sub-series label Audible gives this volume in its TITLE ('Sea of Swords:
                        # Legend of Drizzt: Paths of Darkness, Book 3' - no Audible subtitle) - the fill below set it, this cleared it on every scan
                        # F587: not when the subtitle IS Audible's after the subtitle step below ('Chainfire Trilogy, Part 1' of 'Chainfire Trilogy,
                        # Part 1, Sword of Truth, Book 9', F584) - it wrote Audible's and the step cut it back on every scan
                        # check 2026-11-15: the subtitle of ANOTHER volume ('Mushoku Tensei' 5 with 'Vol. 20', 'System Collapse' #7 with 'Book 8',
                        # 'The Thrice-Bound Fool' with 'Riyria Revelations, Volume 3') - Audible's subtitle of this recording, else none.
                        # Kept when ABS = Audible (a sub-series number: 'Legend of Drizzt: Neverwinter Saga, Book 3' on #25)
                        new_s = aud_sub or ''
                        if len(new_s) > 70 or re.search(r'(?i)\b(?:sequel|bestsell|author of)\b', new_s) or re.fullmatch(r'(?i)\s*(?:light novel|novel|unabridged)\s*', new_s): new_s = ''
                        # F587 (field loop titles round 6): word / roman numbers count ('Transitions, Book I' on Legend of Drizzt #20 is no subtitle
                        # for 'Forgotten Realms: Transitions, Book 1' - it came back on every scan)
                        from abs_series import _label_text as _lt587
                        if not vol_nums(_lt587(new_s)) or set(vol_nums(_lt587(new_s))) & own_nums:  # never one wrong number for another
                            abs_updates['subtitle'] = new_s
                            log_updates.append(f"Subtitle: '{cur_s}' -> '{new_s}' (number of another volume)")
                    cur_t, cur_s = abs_updates.get('title', title), abs_updates.get('subtitle', meta.get('subtitle')) or ''
                    from abs_series import _subtitle_label as _sbl
                    if (m_ := re.match(r'(?i)^(?:book|volume|vol\.|part|band|teil)\s*(\d+(?:\.\d+)?)\s*[:\-–]\s*(.+)$', cur_s)) and 'lock_title' not in tags \
                            and not _sbl(m_.group(2), ser_now) \
                            and not re.search(r'(?i)\b(?:litrpg|gamelit|adventure|fantasy|novel|series|saga|epic|progression|cultivation|isekai|xianxia|wuxia|romance|thriller|sci-?fi)\b', m_.group(2)) \
                            and any((_ssn(cur_t, x_.get('name')) or _ssn(re.sub(r'(?i)[,:]?\s*(?:book|volume|vol\.|part)?\s*#?\s*\d+(?:\.\d+)?\s*$', '', cur_t), x_.get('name'))
                                     and float(re.findall(r'\d+(?:\.\d+)?', cur_t)[-1]) == float(m_.group(1)))  # 'Dragon Heart: Book 14'
                                    and str(x_.get('sequence') or '').strip() and float(x_['sequence']) == float(m_.group(1))
                                    for x_ in ser_now if re.fullmatch(r'\d+(?:\.\d+)?', str(x_.get('sequence') or '').strip())):
                        # user 2026-11-15: 'Dragon Heart' + 'Book 9: Land of Pain' (every volume titled like the series) -> 'Land of Pain'.
                        # Not a series label ('Volume 3: My Quiet Blacksmith Life in Another World, Book 3') or a tagline ('Book 6: A Deck-Building LitRPG')
                        abs_updates['title'] = m_.group(2).strip(); abs_updates['subtitle'] = ''
                        log_updates.append(f"Title: '{cur_t}' -> '{m_.group(2).strip()}' (the title was the series name, the subtitle the volume's title)")
                    # title loop 2026-11-15 (last title step, so the new-book / Audible title rules above cannot bring it back):
                    # a format label anywhere ('Berserk of Gluttony (Light Novel), Vol. 1' - user: '(Light Novel)' goes) and a genre tagline
                    # after the title ('Melody of Mana 4: A Progression Fantasy', 'System Origin: A LitRPG Adventure (System Universe Book 9)')
                    # -> the subtitle, like 'Defiance of the Fall 4' (only when the subtitle is empty, a series label or that tagline)
                    if 'lock_title' not in tags:
                        cur_t = abs_updates.get('title', title) or ''
                        new_t = re.sub(r'(?i)\s*\((?:unabridged|ungek(?:ü|ue)rzt|light novel)\)(?=\s*(?:[,:]|$|\s))', '', cur_t)
                        new_t = re.sub(r'\s+,', ',', re.sub(r'\s{2,}', ' ', new_t)).strip()
                        # F580 (user 2026-12-07, confirmation round 2): a narrator / edition marker at the end ('(Narrated by Stephen Fry)', '(Full-Cast
                        # Edition)', '(Dramatized Adaptation)') goes - the series field keeps the edition
                        ed580 = title_edition580(new_t) if lib_ok_ else None
                        if ed580: new_t = ed580
                        tag_s = None
                        # F411 (shadow test 2026-12-03): a folder title separates the tagline with ' - ' ('Coast on Fire - An Apocalyptic LitRPG');
                        # the head keeps its own text (a ' - ' inside it stays)
                        sep_rx_ = r'\s*:\s+|\s+[-–]\s+'
                        seps_ = list(re.finditer(sep_rx_, new_t))
                        parts_ = re.split(sep_rx_, new_t)
                        for i_ in range(1, len(parts_)):
                            if not parts_[i_] or not new_t[:seps_[i_ - 1].start()].strip(): continue
                            p_ = re.sub(r'\s*\(([^()]*)\)\s*$', lambda m: '' if _sbl(m.group(1), ser_now) else m.group(0), parts_[i_]).strip()
                            if re.match(r'(?i)^an?\s', p_) and re.search(r'(?i)\b(?:litrpg|gamelit|progression fantasy|progression epic|cultivation|xianxia|wuxia|isekai|dungeon core)\b', p_) \
                                    and len(p_) <= 60 and all(_sbl(x, ser_now) for x in parts_[i_ + 1:] if x):
                                cur_s_ = abs_updates.get('subtitle', meta.get('subtitle')) or ''
                                if not cur_s_ or _sbl(cur_s_, ser_now) or normalize_title_text(cur_s_) == normalize_title_text(p_) or 'lock_subtitle' in tags:
                                    new_t, tag_s = new_t[:seps_[i_ - 1].start()].strip(), p_
                                break
                        # F579 (user 2026-12-07, confirmation round 2): every genre tagline in the title goes to the subtitle, library-wide - also in
                        # brackets and beyond the LitRPG words above ('Stars Awoken (A LitRPG Apocalypse)', 'The House Witch: A Humorous Romantic
                        # Fantasy'); only when the subtitle is empty, an own-series label (or what the subtitle step clears) or that tagline
                        if lib_ok_ and not tag_s and 'lock_subtitle' not in tags and (tg579 := title_tagline579(new_t, ser_now)):
                            from abs_series import clean_series_label_subtitle as _csl579
                            cur_s_ = (abs_updates.get('subtitle', meta.get('subtitle')) or '').strip()
                            if not cur_s_ or _sbl(cur_s_, ser_now) or not _csl579(cur_s_, ser_now, meta.get('language') or lang) \
                                    or normalize_title_text(cur_s_) == normalize_title_text(tg579[1]):
                                new_t, tag_s = tg579
                        # 2026-11-28 (Audible's own title 'Shaman's Crossing, Book One of the Soldier Son Trilogy'): the book's OWN series label
                        # at the end of the title goes, the series field holds it - only for recently added books (the library stays as it is)
                        # F560 (user 2026-12-06): a zero-padded own volume number ('Ishura, Vol. 05', 'Shield Hero Volume 08') -> 'Vol. 5'
                        pad_t = unpad_title_number(new_t, ser_now) if lib_ok_ and new_t else new_t
                        pad_t, new_t = (pad_t != new_t), pad_t
                        lbl_t = title_series_tail(new_t, ser_now, aud_title) if lib_ok_ and new_t else None
                        if lbl_t: new_t = lbl_t
                        # F559 (user 2026-12-06): the title is only the own series label ('Chrysalis 6') and Audible's title of the same recording
                        # names the volume ('Chrysalis 6: Antvance into the Unknown') -> only the volume's name; the series field holds the
                        # label. Not when the series' other library volumes keep the bare label too (Sword Art Online 6-22 + arc subtitle)
                        vol_t = None
                        if lib_ok_ and not lbl_t and not tag_s and not aud_data.get('related_edition') \
                                and (vol_t := label_title_volume(new_t, ser_now, aud_title, abs_updates.get('subtitle', meta.get('subtitle')))) \
                                and (verified_recording(abs_dur, meta.get('narrators'), authors, aud_data) or same_recording_loose(abs_dur, meta.get('narrators'), aud_data)):
                            if not label_title_siblings(lib_id, key, ser_now): new_t = vol_t
                            else:
                                # F564 (user 2026-12-06, field loop titles round 2): the series keeps the bare label (Sword Art Online 6-22 + the
                                # arc as subtitle) - the volume name goes into the EMPTY subtitle like theirs (SAO 1 'Aincrad')
                                if not (abs_updates.get('subtitle', meta.get('subtitle')) or '').strip() and 'lock_subtitle' not in tags:
                                    abs_updates['subtitle'] = vol_t
                                    log_updates.append(f"Subtitle: '' -> '{vol_t}' (the volume name, the series keeps the label title)")
                                vol_t = None
                        else: vol_t = None
                        # F563 (user 2026-12-06): a series whose volumes are partly titled with only the volume name (F559) - every volume
                        # takes only the name ('12 Miles Below VI: The Icon of Stars' -> 'The Icon of Stars'); the series field holds the label
                        if lib_ok_ and not lbl_t and not tag_s and not vol_t and not label_title_siblings(lib_id, key, ser_now) \
                                and (lp_ := label_prefix_volume563(new_t, abs_updates.get('subtitle', meta.get('subtitle')), ser_now, aud_title, aud_sub)) \
                                and (lp_[1] == (abs_updates.get('subtitle', meta.get('subtitle')) or '').strip() or 'lock_subtitle' not in tags) \
                                and volume_name_series563(lib_id, key, ser_now):
                            new_t, vol_t, old563 = lp_[0], lp_[0], (abs_updates.get('subtitle', meta.get('subtitle')) or '').strip()
                            if lp_[1] != old563:
                                abs_updates['subtitle'] = lp_[1]
                                log_updates.append(f"Subtitle: '{old563}' -> '{lp_[1]}' (the volume name went to the title)")
                        # F574 (user 2026-12-07, field loop titles round 4): the own series' FULL name in front of the volume's own name
                        # ('Lockwood & Co.: The Hollow Boy', 'Syl: Nucleus') -> only the name, for every volume (reverses F466's sibling keep)
                        pre574 = None
                        # F592 (confirmation round 8): also Audible's own name for the series ('Life Reset: Hobnobbing' on New Era Online #3)
                        if lib_ok_ and new_t and (pre574 := own_prefix_title574(new_t, list(ser_now) + [{'name': x_.get('name')} for x_ in md_raw.get('series') or [] if isinstance(x_, dict)]
                                                                                + aud_series_aliases592(lib_id, key, ser_now, aud_sub))):
                            new_t = pre574
                        # F582 (field loop titles round 6): a ':'-part of the own name ('Fate of the Jedi: Omen') or the full name without ':'
                        # ('Lockwood & Co. The Creeping Shadow') in front, where the series' other volumes are bare
                        elif lib_ok_ and new_t and (pre574 := own_part_prefix582(new_t, ser_now, lib_id, key)):
                            new_t = pre574
                        # F629 (pre-embed check 2026-12-08): '<hero> and the <name>' in the series '<hero> and the <X>' whose other volumes are
                        # bare and one of them is Audible's '<series>: <name>' ('Percy Jackson and the Lightning Thief' -> 'The Lightning Thief')
                        elif lib_ok_ and new_t and (pre574 := hero_prefix_title629(new_t, ser_now, lib_id, key)):
                            new_t = pre574
                        # F597 (confirmation round 8): only the own series' name ('Vigor Mortis' #1) while Audible and most other volumes carry
                        # the series' label ('Vigor Mortis: Volume 1') -> Audible's label title (one form per series)
                        lt597 = None
                        if lib_ok_ and new_t and not pre574 and not lbl_t and not vol_t \
                                and (lt597 := label_title597(lib_id, key, ser_now, new_t, aud_title, md_raw.get('series'))):
                            new_t = lt597
                        # F601 (field loop titles round 11): the title is only the own series' name, the volume's name in the subtitle, the
                        # other volumes bare names (Infinity Blade 2 'Infinity Blade' + 'Redemption') -> the name is the title
                        t601 = sp605 = None
                        if lib_ok_ and new_t and not pre574 and not lt597 and 'lock_subtitle' not in tags \
                                and (t601 := series_name_title601(lib_id, key, ser_now, new_t, abs_updates.get('subtitle', meta.get('subtitle')))):
                            new_t, old601 = t601, abs_updates.get('subtitle', meta.get('subtitle')) or ''
                            if (meta.get('subtitle') or '').strip():
                                abs_updates['subtitle'] = ''
                                log_updates.append(f"Subtitle: '{old601}' -> '' (the volume name went to the title)")
                            else:  # an earlier rule of this run set it (Audible's subtitle of a new book): nothing to write
                                abs_updates.pop('subtitle', None); log_updates[:] = [x for x in log_updates if not x.startswith('Subtitle:')]
                        # F605: '<name>: <subtitle>' with an empty subtitle where the series' other volumes split it (Nevermoor 3 'Hollowpox')
                        elif lib_ok_ and new_t and not pre574 and not lt597 and not tag_s and 'lock_subtitle' not in tags \
                                and (sp605 := split_title605(lib_id, key, ser_now, new_t, abs_updates.get('subtitle', meta.get('subtitle')))):
                            new_t = sp605[0]
                            abs_updates['subtitle'] = sp605[1]
                            log_updates.append(f"Subtitle: '' -> '{sp605[1]}' (the series' other volumes split title and subtitle)")
                        # F606: the series field's spelling of the name in a label title ('A Practical Guide To Evil II' -> 'to')
                        c606 = title_case606(lib_id, key, ser_now, new_t) if lib_ok_ and new_t else None
                        if c606: new_t = c606
                        # F604: broken quoting from Audible (`'Duel"" and ""Throttle""`)
                        from abs_series import fix_quotes604 as _fq604
                        q604 = lib_ok_ and new_t and _fq604(new_t) != new_t
                        if q604: new_t = _fq604(new_t)
                        if new_t and new_t == title and cur_t != title:  # an earlier rule set Audible's glued title, this step cuts it back: no change
                            abs_updates.pop('title', None); log_updates[:] = [x for x in log_updates if not x.startswith('Title:')]
                        elif new_t and new_t != cur_t:
                            abs_updates['title'] = new_t
                            log_updates.append(f"Title: '{cur_t}' -> '{new_t}' ({'the volume name was the subtitle' if t601 else 'split like the series' if sp605 else 'the series spelling' if c606 else 'broken quotes' if q604 else 'the own series name in front' if pre574 else 'the label form of the series' if lt597 else 'tagline to the subtitle' if tag_s else 'own series label' if lbl_t else 'the volume name of the label title' if vol_t else 'zero-padded number' if pad_t else 'edition marker' if ed580 else 'format label'})")
                            old_s_ = abs_updates.get('subtitle', meta.get('subtitle')) or ''
                            if tag_s and 'lock_subtitle' not in tags and old_s_ != tag_s:
                                abs_updates['subtitle'] = tag_s
                                log_updates.append(f"Subtitle: '{old_s_}' -> '{tag_s}'")
                    # user 2026-11-15: a subtitle that only names the book's own series and number goes ('Defiance of the Fall, Book 6'), also
                    # in brackets at the end ('A LitRPG Adventure (Defiance of the Fall, Book 5)') - last, so no rule above sets it again
                    from abs_series import clean_series_label_subtitle as _csl
                    cur_s = abs_updates.get('subtitle', meta.get('subtitle')) or ''
                    # subtitle loop 2026-11-15: a subtitle of ANOTHER edition / book ('Testimonios sobre ...' on Grave Peril, 'An Evans Pack
                    # Story' on Storm Glass, 'Sons of Ares #1' on Red Rising): same recording, not Audible's, no word in common with the
                    # title, series, authors, Audible's title / subtitle or the description - Audible's subtitle (or none). Taglines stay.
                    st_ = {'the', 'and', 'of', 'a', 'an', 'in', 'to', 'for', 'book', 'books', 'series', 'novel', 'volume', 'vol', 'part', 'story',
                           'tale', 'tales', 'from', 'with', 'edition', 'saga', 'trilogy'}
                    from abs_series import series_label as _sl617, _label_text as _lt617  # F617
                    ws_ = lambda t: {x for x in re.findall(r"[a-z]{4,}", fold_accents(re.sub(r'<[^>]+>', ' ', str(t or ''))).lower()) if x not in st_}
                    if cur_s and not ({'lock_subtitle', 'lock_title'} & set(tags)) and normalize_title_text(cur_s) != normalize_title_text(aud_sub or '') \
                            and _csl(cur_s, ser_now, meta.get('language') or lang) == cur_s \
                            and not re.match(r'(?i)^an?\s.*\b(?:litrpg|gamelit|fantasy|sci-?fi|epic|adventure|isekai|cultivation|novel|saga)\b', cur_s) \
                            and same_recording(abs_dur, meta.get('narrators'), aud_data) and ws_(cur_s) \
                            and ((LAST_WRITTEN.get(key) or {}).get('subtitle') or {}).get('ours') != listing_value('subtitle', cur_s) \
                            and not (lib_ok_ and not _csl(aud_sub or '', ser_now, meta.get('language') or lang)
                                     and _sl617(_lt617(abs_updates.get('title', title) or ''), ser_now)) \
                            and not (ws_(cur_s) & (ws_(abs_updates.get('title', title)) | ws_(' '.join(x_.get('name') or '' for x_ in ser_now)) | ws_(' '.join(authors or []))
                                                   | ws_(aud_data.get('title_raw')) | ws_(aud_sub) | ws_(meta.get('description')) | ws_(aud_data.get('summary')))):
                        abs_updates['subtitle'] = aud_sub or ''
                        log_updates.append(f"Subtitle: '{cur_s}' -> '{aud_sub or ''}' (subtitle of another edition)")
                        cur_s = aud_sub or ''
                    # F565 (field loop titles round 2): an EMPTY subtitle takes Audible's volume subtitle of the same recording when the
                    # series' other volumes carry theirs (Overlord 1 'The Undead King', 86--EIGHTY-SIX 10 'Fragmental Neoteny') - never a
                    # tagline, label, number, series name or marketing line (nothing a subtitle rule here would clear)
                    from abs_series import _MARKETING as _mk565
                    from abs_series import _GENRE567 as _g586
                    # F586: also the tagline at the end of Audible's title when the rest is the book's title ('The Primal Hunter 7 - A LitRPG Adventure')
                    if lib_ok_ and not cur_s and not ({'lock_subtitle', 'lock_title'} & set(tags)) \
                            and (a565 := genre_tagline586(lib_id, key, ser_now, abs_updates.get('title', title) or '', aud_title, aud_sub, meta.get('language') or lang)) \
                            and same_recording(abs_dur, meta.get('narrators'), aud_data):
                        # F586 (field loop titles round 6): Audible's genre tagline, when the series' other volumes carry it ('A LitRPG Adventure')
                        abs_updates['subtitle'] = a565
                        log_updates.append(f"Subtitle: '' -> '{a565}' (Audible's genre tagline, like the series' other volumes)")
                        cur_s = a565
                    elif lib_ok_ and not cur_s and (a565 := (aud_sub or '').strip()) and not ({'lock_subtitle', 'lock_title'} & set(tags)) \
                            and len(a565) <= 70 and not re.search(r'\d|[()\[\]]', a565) and not re.match(r'(?i)^an?\s', a565) \
                            and _csl(a565, ser_now, meta.get('language') or lang) == a565 and not _sbl(a565, ser_now) and not RE_SERIES_LABEL_SUB.fullmatch(a565) \
                            and not RE_GENERIC_SUBTITLE.fullmatch(a565) and not _mk565.search(a565) \
                            and normalize_title_text(a565) not in normalize_title_text(abs_updates.get('title', title) or '') \
                            and same_recording(abs_dur, meta.get('narrators'), aud_data) and subtitle_siblings565(lib_id, key, ser_now):
                        abs_updates['subtitle'] = a565
                        log_updates.append(f"Subtitle: '' -> '{a565}' (Audible's volume subtitle, like the series' other volumes)")
                        cur_s = a565
                    elif lib_ok_ and not cur_s and not ({'lock_subtitle', 'lock_title'} & set(tags)) \
                            and (a565 := subseries_label594(lib_id, key, ser_now, abs_updates.get('title', title) or '', aud_title, aud_sub, md_raw.get('series'))):
                        # F594 (confirmation round 8): the sub-series label Audible gives this volume, in the series' form (Drizzt 1 / 12 / 13)
                        abs_updates['subtitle'] = a565
                        log_updates.append(f"Subtitle: '' -> '{a565}' (Audible's sub-series label, like the series' other volumes)")
                        cur_s = a565
                    elif lib_ok_ and not cur_s and not ({'lock_subtitle', 'lock_title'} & set(tags)) \
                            and (a565 := subseries_label607(lib_id, key, ser_now, aud_sub, md_raw.get('series'))):
                        # F607 (field loop titles round 11): Audible's bare sub-series label, like another volume of it (Thomas Covenant 8)
                        abs_updates['subtitle'] = a565
                        log_updates.append(f"Subtitle: '' -> '{a565}' (Audible's sub-series label, like another volume of it)")
                        cur_s = a565
                    new_s = _csl(cur_s, abs_updates.get('series') or meta.get('series') or [], meta.get('language') or lang)
                    sub_why_ = 'only the series name and number' if not new_s or new_s != cur_s.strip() else ''
                    from abs_series import _MARKETING as _mk_
                    if _mk_.search(cur_s or ''): sub_why_ = 'a marketing line'
                    t_fin = abs_updates.get('title', title) or ''
                    if new_s and len(normalize_title_text(new_s).split()) >= 1 and (not aud_title or normalize_title_text(t_fin).startswith(normalize_title_text(aud_title))) \
                            and (normalize_title_text(new_s) == normalize_title_text(t_fin) or f" {normalize_title_text(new_s)} " in f" {normalize_title_text(t_fin)} "):
                        new_s = ''  # subtitle loop 2026-11-15: the subtitle repeats the title ('Clariel: The Lost Abhorsen' + 'The Lost Abhorsen')
                    if new_s and any(normalize_title_text(t_fin[m562.end():]) == normalize_title_text(new_s) for m562 in re.finditer(r'\s*:\s+|\s+[-–]\s+', t_fin)
                                     if normalize_title_text(t_fin[:m562.start()])):
                        # F562 (user 2026-12-06): the title already ends with the subtitle - also when Audible's title differs ('The Faraway
                        # Paladin: The Boy in the City of the Dead' + that subtitle; Audible 'The Faraway Paladin: Volume 1')
                        new_s, sub_why_ = '', 'repeats the title'
                    if new_s and label_title_sub571(new_s, t_fin, ser_now):
                        new_s, sub_why_ = '', 'own label + the title'  # F571: 'Book 11 - The Titan of Baleros' on that title
                    from abs_series import other_number_label570 as _onl570
                    if new_s and _onl570(new_s, abs_updates.get('series') or meta.get('series') or []):
                        # F570 (user 2026-12-06): an own-series label with ANOTHER number than the series field ('Awaken Online, Book 12' on #8)
                        new_s, sub_why_ = '', 'own series label with another number'
                    from abs_series import bracket_own_label611 as _bol611
                    if lib_ok_ and new_s and (b611_ := _bol611(new_s, abs_updates.get('series') or meta.get('series') or [])):
                        # F611 (field loop titles round 13): the own series' label in brackets behind a sub-series / parent label ('Light of
                        # Terra, Book 4 (The Duchy of Terra, Book 1)' on The Duchy of Terra #4) -> the label in front ('Shadow of Terra, Book 1' form)
                        new_s, sub_why_ = b611_, 'own series label in brackets'
                    if lib_ok_ and new_s and (m602 := re.match(r'^(.+?)\s*:\s+(.+)$', new_s.strip())) and normalize_title_text(m602.group(1)) == normalize_title_text(t_fin) \
                            and len(normalize_title_text(m602.group(2))) >= 3:
                        # F602 (field loop titles round 11): the subtitle repeats the title before ': ' ('I Had That Same Dream Again: The Complete
                        # Manga Collection' on that title) -> the rest
                        new_s, sub_why_ = _csl(m602.group(2).strip(), abs_updates.get('series') or meta.get('series') or [], meta.get('language') or lang), 'repeats the title'
                    from abs_series import fix_quotes604 as _fq604s
                    if lib_ok_ and new_s and (fq604_ := _fq604s(new_s)) != new_s:
                        new_s, sub_why_ = fq604_, 'broken quotes'  # F604 (field loop titles round 11): `Includes 'Duel"" and ""Throttle""`
                    from abs_series import tagline_case609 as _tc609
                    if lib_ok_ and new_s and (tc609_ := _tc609(new_s)) != new_s:
                        new_s, sub_why_ = tc609_, 'genre word spelling'  # F609 (field loop titles round 12): 'A litRPG Saga' -> 'A LitRPG Saga'
                    if lib_ok_ and new_s and (m_ov := re.match(r'^(.*?\D)\s*(\d+(?:\.\d+)?)\s*$', new_s)) and normalize_title_text(m_ov.group(1)) \
                            and (t_ov := re.search(re.escape(normalize_title_text(m_ov.group(1))) + r'\s*(\d+(?:\.\d+)?)', normalize_title_text(t_fin))) \
                            and float(t_ov.group(1)) != float(m_ov.group(2)):
                        # loop 2026-11-30 (F80): the subtitle names the title's own label with ANOTHER number ('Legend of the Arch Magus:
                        # Publisher's Pack 3' + 'Publisher's Pack 1') - another volume's subtitle: Audible's of this recording, else none
                        new_s = (aud_sub or '') if (aud_sub and same_recording(abs_dur, meta.get('narrators'), aud_data)) else ''
                        sub_why_ = "another volume's subtitle"
                    if new_s != cur_s and not ({'lock_subtitle', 'lock_title'} & set(tags)):
                        if meta.get('subtitle') or new_s: abs_updates['subtitle'] = new_s
                        else:
                            abs_updates.pop('subtitle', None); log_updates[:] = [x for x in log_updates if not x.startswith('Subtitle:')]
                        if (meta.get('subtitle') or '') != new_s: log_updates.append(f"Subtitle: '{cur_s}' -> '{new_s}' ({sub_why_ or 'only the series name and number'})")
                    # user 2026-11-28 ("so, wie die Metadaten sauberer werden"): a subtitle that only says what kind of book it is ('A Novel',
                    # 'A Thriller', 'A Novella') carries no information - it goes (the file-tag guard below keeps it when ABS would restore it)
                    gen_s = abs_updates.get('subtitle', meta.get('subtitle')) or ''
                    from abs_series import marketing_subtitle as _mks
                    # F286 (parallel review round 5): F170 / F270 are for NEWLY ADDED books only - lib_ok_ includes NEW_RULES_LIBRARY (on), the next
                    # full scan would have cleared ~305 library subtitles ('A LitRPG Adventure', 'Dragonlady of Pern: ...'). Generic ones as before
                    keep472_ = label_subtitle_keep(gen_s)  # F472: a real subtitle in label form (edition note, descriptive phrase)
                    # F588 (run fl1-r6-20261207: Primal Hunter 7, Mage Tank 3 ... 19 books 'No metadata updates necessary'): the genre tagline the
                    # series' other volumes carry (F586) is the series' form, no marketing tail - F170 took back what F586 had just set
                    # F589: also the volume's own Audible tagline that genre_tagline586 takes (no library volume carries it yet: The Ten Realms)
                    g589_ = (genre_tagline586(lib_id, key, ser_now, abs_updates.get('title', title) or '', aud_title, aud_sub, meta.get('language') or lang) or '') \
                        if lib_ok_ and _g586.match(gen_s.strip()) else ''
                    keep586_ = lib_ok_ and bool(gen_s.strip()) and bool(_g586.match(gen_s.strip())) and (tagline_siblings586(lib_id, key, ser_now, gen_s.strip())
                                                                                                         or normalize_title_text(gen_s) == normalize_title_text(g589_)
                                                                                                         # F617: the book's OWN Audible tagline it carries already ('Mark of the Founder: A litRPG Saga' -> 'A litRPG Saga', Beastborne 1)
                                                                                                         or (bool(meta.get('subtitle')) and normalize_title_text(gen_s) == normalize_title_text(meta.get('subtitle'))
                                                                                                             and normalize_title_text(gen_s) == normalize_title_text(aud_genre_tagline589(
                                                                                                                 abs_updates.get('title', title) or '', aud_title, aud_sub, ser_now, meta.get('language') or lang) or '')))
                    if keep586_ and g589_ and g589_ != gen_s.strip() and normalize_title_text(g589_) == normalize_title_text(gen_s) and not meta.get('subtitle') \
                            and not ({'lock_subtitle', 'lock_title'} & set(tags)):
                        # F589: a tagline this run adds takes the series' spelling ('A litRPG Adventure' -> 'A LitRPG Adventure', Rogue Dungeon 2 / 5)
                        abs_updates['subtitle'] = gen_s = g589_
                        log_updates[:] = [x for x in log_updates if not x.startswith('Subtitle:')] + [f"Subtitle: '' -> '{g589_}' (Audible's genre tagline in the series' spelling)"]
                    if gen_s and not ({'lock_subtitle', 'lock_title'} & set(tags)) and (
                            (lib_ok_ and RE_GENERIC_SUBTITLE.fullmatch(gen_s.strip())) or ((recent_ or not meta.get('subtitle')) and ((_mks(gen_s) and not keep586_) or (RE_SERIES_LABEL_SUB.fullmatch(gen_s.strip())
                             # F373 (parallel review round 23): only a label of the book's OWN series ('Shadow of Terra, Book 2' on Duchy of Terra #8 is the
                             # sub-series - its only mention; clean_series_label_subtitle keeps it too)
                             and not label_names_other_volume(gen_s, ser_now) and keep472_ is None
                             # F611: the label in front of the own series' bracketed label names ANOTHER series ('Light of Terra, Book 4' of
                             # Audible's 'Light of Terra, Book 4 (The Duchy of Terra, Book 1)' on Duchy of Terra #4) - no own label, it stays
                             and not (lib_ok_ and any(_bol611(x_ or '', ser_now) == gen_s.strip() for x_ in (aud_sub, meta.get('subtitle'))))
                             # F594 (confirmation round 8): a sub-series label in the series' form stays ('Legend of Drizzt: Dark Elf Trilogy, Book 1')
                             and not (lib_ok_ and subseries_form594(lib_id, key, ser_now, gen_s)))))):  # F307: also a subtitle this run adds; F374; F382 ser_now
                        # F170: also a series' marketing tail ('A Military Portal Fantasy LitRPG Series' - Audible's own subtitle of The Second Realm)
                        abs_updates['subtitle'] = ''
                        log_updates[:] = [x for x in log_updates if not x.startswith('Subtitle:')]
                        if meta.get('subtitle'): log_updates.append(f"Subtitle: '{meta.get('subtitle')}' -> '' ({'a series marketing tail' if _mks(gen_s) else 'only says what kind of book it is'})")
                        else: abs_updates.pop('subtitle', None)
                    elif gen_s and keep472_ and keep472_ != gen_s.strip() and not ({'lock_subtitle', 'lock_title'} & set(tags)) and (recent_ or not meta.get('subtitle')) \
                            and RE_SERIES_LABEL_SUB.fullmatch(gen_s.strip()) and not label_names_other_volume(gen_s, ser_now) and not _mks(gen_s):
                        # F472: only the own series label after the real subtitle goes (Tai-Pan)
                        abs_updates['subtitle'] = keep472_
                        log_updates[:] = [x for x in log_updates if not x.startswith('Subtitle:')]
                        log_updates.append(f"Subtitle: '{meta.get('subtitle') or ''}' -> '{keep472_}' (the series label after the subtitle)")

                    # recording details come only from the SAME recording: runtime within EDITION_FILL_MIN (unknown ABS runtime: as before)
                    same_rec_rt = not (abs_dur and aud_data.get('runtime_sec')) or abs(abs_dur - aud_data['runtime_sec']) <= EDITION_FILL_MIN * 60
                    # F445: the details (only these) also from a long recording within 2 % with a shared narrator; same_rec_rt itself (series /
                    # title decisions below) is unchanged
                    same_rec_fill_ = same_rec_rt or same_recording_loose(abs_dur, meta.get('narrators') or folder_narrators(item_data), aud_data)
                    if not same_rec_fill_: logging.info(f"        ⏭️ Narrators/publisher/year/abridged not taken: runtime differs by {abs(abs_dur - aud_data['runtime_sec']) // 60:.0f} min (other recording)")
                    elif not same_rec_rt: logging.info(f"        ℹ️ Runtime differs by {abs(abs_dur - aud_data['runtime_sec']) // 60:.0f} min (< 2 %), same narrator: the same recording")
                    new_pub = (md_raw.get('publisher') or {}).get('name') if same_rec_fill_ else None
                    # loop 2026-11-29 ('Atmende B&uuml;cher GmbH'): Audible's value can carry HTML entities - written as the text they mean
                    new_pub = html_lib.unescape(new_pub).strip() if new_pub else new_pub
                    # Publisher and year are only filled when empty (Audible has the audiobook edition's data)
                    if 'lock_publisher' not in tags:
                        if new_pub and not meta.get('publisher'):
                            abs_updates['publisher'] = new_pub
                            log_updates.append(f"Publisher: '{meta.get('publisher')}' -> '{new_pub}'")
                        elif lib_ok_ and meta.get('publisher') and html_lib.unescape(meta['publisher']) != meta['publisher']:
                            abs_updates['publisher'] = re.sub(r'\s+', ' ', html_lib.unescape(meta['publisher'])).strip()
                            log_updates.append(f"Publisher: '{meta['publisher']}' -> '{abs_updates['publisher']}' (HTML entity)")
                        elif lib_ok_ and meta.get('publisher') and meta['publisher'] != meta['publisher'].strip():
                            # audit 2026-11-28: Audible's 'Brilliance Audio ' (trailing space) was written as it came - a second spelling
                            abs_updates['publisher'] = re.sub(r'\s+', ' ', meta['publisher']).strip()
                            log_updates.append(f"Publisher: '{meta['publisher']}' -> '{abs_updates['publisher']}' (spaces)")
                        elif new_pub and same_recording(abs_dur, meta.get('narrators'), aud_data) and new_pub != meta.get('publisher') \
                                and (map_language(meta.get('language') or lang) or '').lower() in ('english', '') \
                                and FOREIGN_EDITION_PUB_RE.search(meta['publisher']) and not FOREIGN_EDITION_NEW_RE.search(new_pub):
                            # publisher loop 2026-11-15: an English recording with the publisher of a foreign or comic edition ("J'ai Lu" on
                            # The Sword of Shannara, 'S. Fischer Verlag', 'NORMA EDITORIAL', 'Marvel Comics Group') - the recording's publisher
                            abs_updates['publisher'] = new_pub
                            log_updates.append(f"Publisher: '{meta.get('publisher')}' -> '{new_pub}' (publisher of another edition)")
                        elif lib_ok_ and new_pub and meta.get('publisher') and PRINT_PLACEHOLDER_PUB_RE.search(meta['publisher']) \
                                and same_recording(abs_dur, meta.get('narrators'), aud_data) \
                                and not PRINT_PLACEHOLDER_PUB_RE.search(new_pub) and not placeholder_publisher(new_pub):
                            # F624: 'Independently Published' (the print edition's KDP value, Casual Farming 3) - Audible's same recording names
                            # the audiobook's publisher (like an Audible placeholder, F72)
                            abs_updates['publisher'] = new_pub
                            log_updates.append(f"Publisher: '{meta.get('publisher')}' -> '{new_pub}' (print placeholder)")
                        elif lib_ok_ and meta.get('publisher') and PUB_FORMAT_TAG_RE.search(meta['publisher']):
                            # F624: 'Oakhill Publishing (CD)' (The Inheritance) - the CD edition's listing: Audible's same recording names the
                            # publisher, else the value without the format tag
                            fmt_new_ = new_pub if new_pub and same_recording(abs_dur, meta.get('narrators'), aud_data) \
                                and not PUB_FORMAT_TAG_RE.search(new_pub) and not placeholder_publisher(new_pub) else PUB_FORMAT_TAG_RE.sub('', meta['publisher']).strip()
                            if fmt_new_ and fmt_new_ != meta['publisher']:
                                abs_updates['publisher'] = fmt_new_
                                log_updates.append(f"Publisher: '{meta['publisher']}' -> '{fmt_new_}' (format tag)")
                    elif new_pub and not meta.get('publisher'): logging.info(f"        🔒 Publisher Update Skipped (Locked): '{new_pub}'")

                    if 'lock_year' not in tags:
                        new_year = parse_release_year(md_raw.get('releaseDate')) if same_rec_fill_ else None  # F445
                        cur_y = re.match(r'\s*(\d{4})', str(meta.get('publishedYear') or ''))
                        if new_year and not meta.get('publishedYear'):
                            abs_updates['publishedYear'] = new_year
                            log_updates.append(f"Year: '{meta.get('publishedYear')}' -> '{new_year}'")
                        elif new_year and not re.fullmatch(r'\s*\d{4}\s*', str(meta.get('publishedYear'))) \
                                and (iso_ := re.search(r'(?<!\d)(1[5-9]\d\d|20\d\d)(?!\d)', str(meta.get('publishedYear')))) and int(iso_.group(1)) <= int(new_year):
                            # F300 (parallel review round 6): '2017-01-01' became Audible's later '2024' - a full date keeps its own year;
                            # F388 (round 29): any date form ('December 28, 2016 (05-16-23)' - Tanya 7 got 2023, then 2020)
                            abs_updates['publishedYear'] = iso_.group(1)
                            log_updates.append(f"Year: '{meta.get('publishedYear')}' -> '{iso_.group(1)}' (the year of the date)")
                        elif new_year and not re.fullmatch(r'\s*\d{4}\s*', str(meta.get('publishedYear'))):
                            abs_updates['publishedYear'] = new_year  # 'April 27, 2018 (07-16-24)' from file tags is no year
                            log_updates.append(f"Year: '{meta.get('publishedYear')}' -> '{new_year}' (not a year)")
                        elif new_year and cur_y and int(cur_y.group(1)) > datetime.now().year and str(new_year) != cur_y.group(1) and int(str(new_year)[:4]) <= datetime.now().year:
                            # a year in the future cannot be right for a file you already have (Baptism of Fire 2027 = the year of an
                            # unreleased re-release whose ASIN the book had): the same recording's release year (round 1, 2026-11-09)
                            abs_updates['publishedYear'] = new_year
                            log_updates.append(f"Year: '{meta.get('publishedYear')}' -> '{new_year}' (year in the future)")
                        elif new_year and cur_y and lib_ok_ and int(cur_y.group(1)) > int(str(new_year)[:4]) and abs_dur and aud_data.get('runtime_sec') \
                                and abs(abs_dur - aud_data['runtime_sec']) <= 120:
                            # audit 2026-11-28 ('A Tangled Road to Justice' 2024, its recording came out 2019): the book cannot be younger than
                            # this recording (runtime to 2 min) - its release year; the Hardcover step below may set an even earlier first release
                            abs_updates['publishedYear'] = new_year
                            log_updates.append(f"Year: '{meta.get('publishedYear')}' -> '{new_year}' (later than this recording's release)")
                    else:
                        new_year = parse_release_year(md_raw.get('releaseDate'))
                        if new_year and not meta.get('publishedYear'): logging.info(f"        🔒 Year Update Skipped (Locked): '{new_year}'")
                    
                    if not new_lang_detected and meta.get('language') and book_lang_allowed(meta['language']):
                        norm = map_language(meta['language'])  # e.g. 'eng' -> 'English' ('spa' in an English/German library stays a visible code)
                        if norm != meta['language']: new_lang_detected = norm
                    if 'lock_language' not in tags:
                        if new_lang_detected and new_lang_detected != meta.get('language'):
                            abs_updates['language'] = new_lang_detected
                            log_updates.append(f"Language: '{meta.get('language')}' -> '{new_lang_detected}'")
                    else:
                        if new_lang_detected and new_lang_detected != meta.get('language'): logging.info(f"        🔒 Language Update Skipped (Locked): '{new_lang_detected}'")
                    
                    fmt = str(md_raw.get('format') or '').lower()
                    if fmt and same_rec_fill_:  # Only decide when Audible actually states a format (of the same recording; F445)
                        new_abridged = 'abridged' in fmt and 'unabridged' not in fmt
                        if new_abridged != bool(meta.get('abridged')):
                            if 'lock_abridged' not in tags:
                                abs_updates['abridged'] = new_abridged
                                log_updates.append(f"Abridged: {meta.get('abridged')} -> {new_abridged}")
                            else: logging.info(f"        🔒 Abridged Update Skipped (Locked): {new_abridged}")

                    if 'lock_genres' not in tags:
                        current_genres = meta.get('genres') or []
                        g_empty_ = not [x for x in current_genres if isinstance(x, str) and x.strip()]
                        from abs_series import canonical_genre as _cg  # genre loop 2026-11-15: the series task's names (no ping-pong)
                        new_genres_list = [g for g in dict.fromkeys(_cg(x) if x else None for x in (map_genre(c.get('name'), aud_data.get('domain'))
                                                                                                    for c in (md_raw.get('categories') or []) if c.get('name'))) if g]
                        from abs_series import genre_key as _gk, rebuild_genres as _rg, genres_from_audible as _gfa, genre_hints as _ghints
                        lads_ = md_raw.get('ladders') or []
                        # F420 (user 2026-12-03: ABS stops reading the file tags - LitRPG / Light Novel came only from them on most books): from
                        # Audible's title, subtitle, series names, summary and publisher and from Hardcover's votes of an earlier run ('gv')
                        hint_g_ = [g_ for g_ in _ghints([title, meta.get('subtitle'), aud_data.get('title_raw'), aud_data.get('subtitle_raw')]
                                                        + [s_.get('name') for s_ in (md_raw.get('series') or []) + (meta.get('series') or []) if isinstance(s_, dict)],
                                                        aud_data.get('summary'), (md_raw.get('publisher') or {}).get('name') or meta.get('publisher'),
                                                        GENRE_HC.get(key) or (HC_CACHE.get(key) or {}).get('gv'), lads_, current_genres, numbered=bool(md_raw.get('series')))
                                   if _gk(g_) not in {_gk(x) for x in current_genres if isinstance(x, str)} | user_dropped(key, 'genres')]
                        cur_h_ = hint_g_ + list(current_genres)
                        new_genres_list = list(dict.fromkeys(hint_g_ + new_genres_list))  # AUD_GENRES: never 'rare'; added below without ladders
                        if lads_:
                            # genre rework 2026-11-16: Audible's ladders with context decide the main genres; existing specific genres stay
                            hcv_ = GENRE_HC.get(key) or (HC_CACHE.get(key) or {}).get('gv')
                            from abs_series import modern_book as _mb
                            # F87: no 'Classics' on books first published since 2000 (user 2026-11-30); F380: the year this run writes counts too (a new
                            # book without file tags has no year yet - 'Across the Green Grass Fields' got Classics, the series task removed it later)
                            mod_ = _mb(abs_updates.get('publishedYear') or meta.get('publishedYear'))
                            rebuilt_ = _rg(cur_h_, lads_, GENRE_MAX or 6, set(GENRE_SERIES_DROPS.get(key) or ()) | ({'classics'} if mod_ else set()) | user_dropped(key, 'genres'), hcv_)
                            m_, sp_, drop_ = _gfa(lads_, cur_h_, hcv_)
                            with IO_LOCK:
                                GENRE_LADDERS[key] = lads_
                                if drop_: GENRE_DROPS[key] = sorted(drop_)
                                else: GENRE_DROPS.pop(key, None)
                            new_genres_list = list(dict.fromkeys(new_genres_list + m_ + sp_))
                            added_genres = []
                            lg_ = journal_last(key, 'genres')
                            series_set_ = bool(lg_ and str(lg_.get('source') or '') == 'genre_series'
                                               and sorted(_gk(x) for x in (lg_.get('new') or []) if isinstance(x, str)) == sorted(_gk(x) for x in current_genres if isinstance(x, str)))
                            if series_set_ and sorted(_gk(x) for x in rebuilt_) != sorted(_gk(x) for x in current_genres if isinstance(x, str)):
                                # audit 2026-11-28 (Death: Genesis 7, The Duchess of Terra ...: the book step and the series task wrote the genres
                                # back and forth in every run): the series task decided them last - it decides again in every scan, the book step
                                # leaves them
                                if hint_g_ and {_gk(x) for x in hint_g_} <= {_gk(x) for x in rebuilt_}:
                                    # F420: a hint genre joins the series task's genres (its rebuild keeps it; the rest stays its decision)
                                    abs_updates['genres'] = [x for x in hint_g_ if _gk(x) in {_gk(y) for y in rebuilt_}] + list(current_genres)
                                    log_updates.append(f"Genres: +{hint_g_} (series task's genres kept)")
                                else: logging.info(f"        ℹ️ Genres kept: set by the series task ({current_genres})")
                            elif rebuilt_ and sorted(_gk(x) for x in rebuilt_) != sorted(_gk(x) for x in current_genres if isinstance(x, str)):  # F360: never an empty genre list
                                # (audit 2026-11-28, A Sacrifice of Light: the same genres in another order were rewritten - only a real change)
                                abs_updates['genres'] = rebuilt_
                                log_updates.append(f"Genres: {current_genres} -> {rebuilt_}")
                        else:
                            have_g = {_gk(c) for c in current_genres}  # 'Science fiction' already there = 'Science Fiction' (no re-add after the genre cleanup)
                            from abs_series import modern_book as _mb
                            added_genres = [g for g in new_genres_list if _gk(g) not in have_g and not have_g.add(_gk(g))
                                            and not (_gk(g) == 'epic' and 'epicfantasy' in have_g)  # the series task drops 'Epic' next to Epic Fantasy
                                            and not (_gk(g) == 'classics' and _mb(abs_updates.get('publishedYear') or meta.get('publishedYear')))  # F87 / F380
                                            and _gk(g) not in user_dropped(key, 'genres')]  # F128: removed by you on the review list
                        with IO_LOCK: AUD_GENRES.update(new_genres_list)
                        from abs_series import tag_theme as _tt  # F425: not 'Magic'
                        cur_tags_ = [t_ for t_ in ((item_data.get('media') or {}).get('tags') or []) if isinstance(t_, str)]
                        th_ = [t_ for t_ in dict.fromkeys(_tt(map_genre(c.get('name'), aud_data.get('domain')) or '') for c in (md_raw.get('categories') or []) if c.get('name'))
                               if t_ and t_ not in cur_tags_ and t_.lower() not in user_dropped(key, 'tags')]  # F128
                        if 'lock_tags' in tags: th_ = []  # code loop 2026-12-01 (F130): lock_tags kept Hardcover's themes and the tag cleanup away, not these
                        journal_last(key, 'asin')
                        th_ = [t_ for t_ in th_ if t_.lower() not in (_UNDONE_TAGS.get(key) or set())]  # F186: what abs_update would drop anyway
                        th_ok_ = []
                        if th_ and abs_update(iid, key, title, {}, meta, 'theme_tags', tags=cur_tags_ + th_, old_tags=cur_tags_):
                            th_ok_ = list(th_)
                            # user 2026-11-15: Audible's theme categories ('Dragons & Mythical Creatures') are tags, not genres
                            logging.info(f"        🔖 Tags: +{th_} (themes from Audible's categories)")
                        if GENRE_MAX and len(current_genres) >= GENRE_MAX: added_genres = []  # full: the series task chose these (no ping-pong)
                        if added_genres:
                            # genre loop 2026-11-15: Audible's genres first - the series task keeps at most GENRE_MAX, Audible's before the rest
                            abs_updates['genres'] = added_genres + current_genres
                            log_updates.append(f"Genres: +{added_genres}")
                    else:
                        current_genres = meta.get('genres') or []
                        from abs_series import canonical_genre as _cg  # genre loop 2026-11-15: the series task's names (no ping-pong)
                        new_genres_list = [g for g in dict.fromkeys(_cg(x) if x else None for x in (map_genre(c.get('name'), aud_data.get('domain'))
                                                                                                    for c in (md_raw.get('categories') or []) if c.get('name'))) if g]
                        from abs_series import genre_key as _gk
                        have_g = {_gk(c) for c in current_genres}  # 'Science fiction' already there = 'Science Fiction' (no re-add after the genre cleanup)
                        added_genres = [g for g in new_genres_list if _gk(g) not in have_g and not have_g.add(_gk(g))
                                        and not (_gk(g) == 'epic' and 'epicfantasy' in have_g)]  # the series task drops 'Epic' next to Epic Fantasy
                        if added_genres: logging.info(f"        🔒 Genre Update Skipped (Locked): +{added_genres}")

                    if 'lock_series' not in tags:
                        # a non-Latin series name hangs on the BOOK, not on the recording: the same title is enough (Spice and Wolf, Solo
                        # Leveling: other recording of the same volume); the language may have been corrected just above ('spa' -> English)
                        nl_book = map_language(abs_updates.get('language') or lang) in ('English', 'German') and (same_rec_rt and bool(abs_dur and aud_data.get('runtime_sec'))
                                   or normalize_title_text(title) == normalize_title_text(aud_data.get('title_raw') or ''))
                        nl_cur = [x for x in (meta.get('series') or []) if x.get('name') and non_latin_script(x['name'])] if nl_book else []
                        if nl_book and not md_raw.get('series'):
                            for x in (meta.get('series') or []):
                                if x.get('name') and non_latin_name(x['name']) and not non_latin_script(x['name']):
                                    logging.info(f"        ⚠️ Series '{x['name']}' does not look English/German and Audible has no series for this book: review list")
                                    add_review(key, title, 'series', x['name'], 'series name does not look English/German; Audible has no series for this book - keep or rename it in ABS')
                        if nl_cur and not md_raw.get('series'):
                            # user rule 2026-11-08: series names are English/German; Audible lists no series for this book -> the foreign one goes
                            keep = [{"name": x.get('name'), "sequence": x.get('sequence')} for x in (meta.get('series') or []) if x.get('name') and x not in nl_cur]
                            logging.info(f"        🔁 Series {', '.join(repr(x['name']) for x in nl_cur)} removed (not English/German, Audible lists no series for this book)")
                            abs_updates['series'] = keep
                            log_updates.append("Series: " + (", ".join(f"'{x['name']}' #{x['sequence']}" for x in keep) or '(none)'))
                        if not md_raw.get('series'):  # Audible lists no series: single-book extras / another author's series name (Elolaivat, Song of Achilles)
                            same_b0 = (same_rec_rt and bool(abs_dur and aud_data.get('runtime_sec'))) or normalize_title_text(title) == normalize_title_text(aud_data.get('title_raw') or '')
                            cur0 = abs_updates.get('series') if 'series' in abs_updates else [{'name': x.get('name'), 'sequence': x.get('sequence')} for x in (meta.get('series') or []) if x.get('name')]
                            cl0, cl0_notes = series_cleanup(lib_id, item_data, cur0, [], authors, set(), same_b0, abs_updates.get('language') or lang)
                            from abs_series import foreign_for_book as _ffb0
                            if same_b0 and (not cl0 or all(non_latin_name(x['name']) or _ffb0(x['name'], abs_updates.get('language') or lang) for x in cl0)):
                                if hit_ := series_by_membership(lib_id, asin, AUDIBLE_API_HOSTS.get(aud_data.get('domain') or 'www.audible.com', 'api.audible.com'), authors, title):
                                    cl0 = [{'name': hit_[0], 'sequence': hit_[1] or None}]
                                    cl0_notes.append(f"-> '{hit_[0]}' #{hit_[1] or '-'} (Audible lists this book in that series' list)")
                            if same_b0 and cl0:  # the book has series: ADD the library series of the author whose Audible list holds it ('Tawny Man')
                                for n_, q_ in series_by_membership(lib_id, asin, AUDIBLE_API_HOSTS.get(aud_data.get('domain') or 'www.audible.com', 'api.audible.com'), authors, title, all_hits=True) or []:
                                    if not any(x['name'].strip().lower() == n_.strip().lower() for x in cl0):
                                        cl0 = cl0 + [{'name': n_, 'sequence': q_}]
                                        cl0_notes.append(f"'{n_}' #{q_} added (Audible lists this book in that series' list)")
                            if cl0 != cur0:
                                for n_ in cl0_notes: logging.info(f"        🧹 Series {n_}")
                                abs_updates['series'] = cl0
                                log_updates.append("Series: " + (", ".join(f"'{x['name']}'" + (f" #{x['sequence']}" if x.get('sequence') else '') for x in cl0) or '(none)'))
                        if (series_list := md_raw.get('series')) and any(not x.get('part') and x.get('asin') for x in series_list):
                            # the product lists a series WITHOUT a number, the series' own list has one for this ASIN (The Spine of the World =
                            # Legend of Drizzt #12, The Magicians' Guild = Black Magician Trilogy #1; audit 2026-11-09)
                            h_ = AUDIBLE_API_HOSTS.get(aud_data.get('domain') or 'www.audible.com')
                            fixed_ = []
                            for x in series_list:
                                if not x.get('part') and x.get('asin') and h_:
                                    q_ = next((q for a_, q, _t in (_series_members(h_, x['asin']) or []) if a_ == asin), '')
                                    if re.fullmatch(r'\d+(\.\d+)?', q_ or ''):
                                        x = dict(x, part=q_); logging.info(f"        🔢 Series '{x.get('name')}' #{q_}: number from Audible's series list")
                                fixed_.append(x)
                            series_list = fixed_
                        if series_list and ((same_rec_rt and bool(abs_dur and aud_data.get('runtime_sec'))) or normalize_title_text(title) == normalize_title_text(aud_data.get('title_raw') or '')):
                            from abs_series import series_key as _skx
                            aud_keys_ = {_skx(x.get('name') or '') for x in series_list}
                            need_ = any(_skx(x.get('name') or '') not in aud_keys_ for x in (meta.get('series') or []))  # ABS has a series Audible does not list
                            sib_ = sibling_series(asin, aud_data.get('domain'), series_list, aud_data.get('title_raw') or title, authors if need_ else None)
                            if sib_:
                                logging.info(f"        ➕ Other recording(s) of this book are also in: {', '.join(x['name'] + (' #' + str(x['part']) if x.get('part') else '') for x in sib_)}")
                                series_list = list(series_list) + sib_
                        if series_list:
                            # ABS series are curated: Audible's series are only taken when the book has none in ABS.
                            # Otherwise only missing numbers of the same series are filled (Audible often lists reading
                            # orders, universes and translations as extra series).
                            cur_list = [{"name": x.get('name'), "sequence": x.get('sequence')} for x in (meta.get('series') or []) if x.get('name')]
                            # User rules 2026-11-08 (same recording only): a series name in a non-Latin script (English/German books)
                            # or a series that is only a folder name of the book path ('Elolaivat', 'Die vergessenen Welten') is
                            # replaced by Audible's series. A folder series only when Audible's series already exists in the library.
                            en_de = map_language(abs_updates.get('language') or lang) in ('English', 'German')
                            ver = same_rec_rt and bool(abs_dur and aud_data.get('runtime_sec'))  # both runtimes known and equal
                            from abs_series import series_key as _skey, series_variant as _svar
                            same = lambda a, b: a == b or (_skey(a) == _skey(b) and _svar(a) == _svar(b))
                            aud_names = [n for s_ in series_list for n in ((s_.get('name') or '').strip(), canonical_series(lib_id, (s_.get('name') or '').strip(), authors)[0]) if n]
                            from abs_series import foreign_for_book as _ffb
                            bad_nl = [x for x in cur_list if nl_book and (non_latin_name(x['name']) or _ffb(x['name'], abs_updates.get('language') or lang))
                                      and (non_latin_script(x['name']) or not any(same(x['name'], n) for n in aud_names))]  # Audible uses this name too: it is the real one
                            bad_fd = [x for x in cur_list if ver and x not in bad_nl and folder_series_name(item_data, x['name'])
                                      and not any(same(x['name'], n) for n in aud_names)]  # a folder named like Audible's series is fine
                            base_list = [x for x in cur_list if x not in bad_nl and x not in bad_fd]
                            new_list = [dict(x) for x in base_list]
                            book_variant = _svar(f"{title} {aud_data.get('title_raw', '')} {aud_data.get('subtitle_raw', '')}")
                            ignored = []
                            for s_obj in series_list:
                                s_name = (s_obj.get('name') or '').strip()
                                if not s_name: continue
                                if _svar(s_name) - book_variant:  # 'The Witcher (Full-Cast Editions)' on a normal edition
                                    ignored.append(f"{s_name} (other edition)"); continue
                                s_seq = None
                                if part_txt := s_obj.get('part'):
                                    if m := re.search(r'(\d+(?:\.\d+)?)', str(part_txt)): s_seq = m.group(1)
                                rng_ = re.match(r'\s*(\d+(?:\.\d+)?)\s*[-–]\s*(\d+(?:\.\d+)?)\s*$', str(part_txt or ''))
                                if s_seq is not None and rng_ and (is_boxset_title(title) or re.search(r"(?i)\b(?:pack|omnibus|collection|complete|bundle|books?\s+\d+\s*[-–&,]|box)\b", f"{title} {aud_data.get('title_raw') or ''} {aud_data.get('subtitle_raw') or ''}")
                                                                   # F639 (import check 2026-12-11, 'Once and Future King' #1-5 = folder '01-05 - The Once and
                                                                   # Future King'): the book folder names the same range - an omnibus without a pack word
                                                                   or folder_range639(item_data) == f"{strip_lead0(rng_.group(1))}-{strip_lead0(rng_.group(2))}"):
                                    # user decision 2026-11-09: a pack / omnibus keeps Audible's own range as its number ('1-2' for Publisher's
                                    # Pack 1, '3-4' for Pack 2) - it says exactly which volumes the book holds
                                    s_seq = f"{rng_.group(1)}-{rng_.group(2)}"
                                elif s_seq is not None and (is_boxset_title(abs_updates.get('title') or title) or is_boxset_title(aud_data.get('title_raw') or '') or is_boxset_subtitle(aud_data.get('subtitle_raw'))):  # 'Trilogie 1-3' is not book 5; Audible's TITLE only ('Black Magician Trilogy, Book 3' as subtitle is no box set)
                                    logging.info(f"        ℹ️ Series '{s_name}': no number for a box set / collection ('{title}')")
                                    s_seq = None
                                elif s_seq is None and not is_boxset_title(title):
                                    aud_t, aud_s = aud_data.get('title_raw', ''), aud_data.get('subtitle_raw', '')
                                    text = f"{aud_t} {aud_s}".strip()
                                    pattern = re.escape(s_name) + r'[\s:,-]+(?:Book\s+|Band\s+|Teil\s+|Vol\.?\s*)?(\d+(?:\.\d+)?)'
                                    if text and (m := re.search(pattern, text, re.IGNORECASE)): s_seq = m.group(1)
                                # Audible's own title says 'Vol. 8', the series lists #2 (Mushoku Tensei: Audible counts parts there): if the ABS
                                # title names the same single volume and the series name is part of the title, the title's volume wins
                                if s_seq and not is_boxset_title(title):
                                    # only an EXPLICIT 'Vol./Volume/Book N' (not 'Metro 2033'), N < 1000, and the FULL series name in the title
                                    # ('Threads of Destiny: Volume 1' is Destiny Cycle #4 - 'destiny' alone matched, 2026-11-08)
                                    _xv = lambda t: {strip_lead0(m) for m in re.findall(r'(?i)\b(?:vol(?:ume)?\.?|book|band)\s*(\d{1,3})\b', t or '')}
                                    tv_a, tv_b = _xv(aud_data.get('title_raw')), _xv(abs_updates.get('title') or title)
                                    _nn = lambda t: re.sub(r'[^a-z0-9]+', ' ', (t or '').lower()).strip()
                                    if len(tv_a) == 1 and tv_a == tv_b and s_seq.lstrip('0') not in tv_a and '.' not in s_seq \
                                            and len(_nn(s_name)) >= 8 and _nn(s_name) in _nn(aud_data.get('title_raw')):
                                        logging.info(f"        🔢 Series '{s_name}': Audible lists #{s_seq}, but its title and the ABS title say volume {next(iter(tv_a))}: #{next(iter(tv_a))}")
                                        s_seq = next(iter(tv_a))
                                if folder_fix and s_seq and s_seq != folder_fix['num'] and folder_fix['num'] in extract_volume(aud_data.get('title_raw') or folder_fix['title']):
                                    s_seq = folder_fix['num']  # Audible counts parts ('#2' for Vol. 8): folder and title agree on the volume
                                canon, why = canonical_series(lib_id, s_name, authors, book_variant)
                                existing = next((x for x in new_list if same(x['name'], canon)), None)
                                if existing:
                                    if why: logging.info(f"        🔗 Series '{s_name}' -> '{canon}' ({'alias list' if why == 'alias' else 'existing ABS series'})")
                                    if lib_ok_ and ver and not rng_ and range_clash629(lib_id, existing['name'], existing.get('sequence'), abs_updates.get('title') or title, aud_data):
                                        # F629 (pre-embed check 2026-12-08): 'Working for Bigfoot' 'The Dresden Files #1-3' - no omnibus, the library's
                                        # Storm Front holds #1: the range goes, Audible's number of the same recording (none there) instead
                                        logging.info(f"        🔢 Series '{canon}': #{existing['sequence']} -> {'#' + s_seq if s_seq else 'no number'} (a range on a book that is no omnibus; other volumes hold those numbers)")
                                        existing['sequence'] = s_seq
                                    elif not existing.get('sequence') and s_seq: existing['sequence'] = s_seq
                                    elif s_seq and existing.get('sequence') and str(existing['sequence']) != str(s_seq) and re.fullmatch(r'0+\d+(?:\.\d+)?', str(existing['sequence']).strip()) \
                                            and str(existing['sequence']).strip().lstrip('0') == str(s_seq).strip():
                                        existing['sequence'] = s_seq  # '04' -> '4' (a zero-padded file-name number, same value)
                                    elif s_seq and existing.get('sequence') and str(existing['sequence']) != str(s_seq) \
                                            and (m_lq := re.fullmatch(r'(?i)\s*(?:book|vol(?:ume)?\.?|band|teil|part|no\.?|#)\s*0*(\d+(?:\.\d+)?)\s*', str(existing['sequence']))) \
                                            and m_lq.group(1) == str(s_seq).strip().lstrip('0'):
                                        # 2026-11-28 ('The Fall of Neverdark': file tags gave 'Book 4'): a word before the number is no number - Audible's, same value
                                        logging.info(f"        🔢 Series '{canon}': #{existing['sequence']} -> #{s_seq} (the label word is no part of the number)")
                                        existing['sequence'] = s_seq
                                    elif s_seq and existing.get('sequence') and str(existing['sequence']) != str(s_seq):
                                        proven_fix = ((SEARCH_CTX.get('seq_fix') or {}).get(asin) or {}) if asin_from_search else {}
                                        if ver and (seq_shared(lib_id, existing['name'], existing['sequence']) or (folder_fix and (asin_from_search or folder_fix.get('same')))):  # ABS number is no evidence
                                            new_q = s_seq
                                            if folder_fix and s_seq != folder_fix['num'] and folder_fix['num'] in extract_volume(aud_data.get('title_raw') or folder_fix['title']):
                                                new_q = folder_fix['num']  # Audible counts parts ('#2' for Vol. 8): the folder and the title agree on the volume
                                            logging.info(f"        🔢 Series '{canon}': ABS #{existing['sequence']} is shared by several books / belongs to another volume -> #{new_q}")
                                            existing['sequence'] = new_q
                                        elif rng_ and ver and re.fullmatch(r'\s*' + re.escape(rng_.group(1)) + r'(?:\.0)?\s*', str(existing['sequence'])):
                                            # the ABS number is the first volume of Audible's range (Publisher's Pack 4 = #7): the range says more ('7-8')
                                            logging.info(f"        🔢 Series '{canon}': #{existing['sequence']} -> #{s_seq} (the pack holds volumes {s_seq})")
                                            existing['sequence'] = s_seq
                                        elif ver and any(k == ck_ or difflib.SequenceMatcher(None, k, ck_).ratio() >= 0.9 for k in proven_fix for ck_, _ in _series_pairs([{'name': existing['name']}])) \
                                                and not {t_.split('|')[0] for t_ in SEQ_TITLES.get((lib_id, str(existing['name']).strip().lower(), str(s_seq).strip()), ())} - {normalize_title_text(title)}:
                                            # realistic test 2026-11-16: 'The Heroes' is First Law World #5 in the user's reading order (1-10), Audible's
                                            # list says #2 - which is 'Before They Are Hanged' in this library: an own, consistent numbering, not an error
                                            logging.info(f"        🔢 Series '{canon}': ABS #{existing['sequence']} was proven wrong by Audible's series list -> #{s_seq}")
                                            existing['sequence'] = s_seq
                                        elif ver and any(o is not existing and str(o.get('sequence') or '') == str(existing['sequence']) and not same(o['name'], existing['name'])
                                                         and any(same(o['name'], n_) for n_ in aud_names) for o in new_list):
                                            # 'Fitz and the Fool' #16 = the book's 'Realm of the Elderlings' number, Audible (same recording): Fitz #3, Realm #16
                                            logging.info(f"        🔢 Series '{canon}': ABS #{existing['sequence']} is the number of another series of this book -> Audible #{s_seq}")
                                            existing['sequence'] = s_seq
                                        elif ver and hc_agrees_number(key, existing['name'], s_seq) \
                                                and not {t_.split('|')[0] for t_ in SEQ_TITLES.get((lib_id, str(existing['name']).strip().lower(), str(s_seq).strip()), ())} - {normalize_title_text(title)}:
                                            # user 2026-11-17 ('Fractal Noise' stayed #0.5 although Audible says #2): Audible AND Hardcover name the same
                                            # number and no other library book of this series holds it -> the ABS number is no own numbering, it is wrong.
                                            # Own reading orders stay: Dune 2-6 (Audible 13-17, Hardcover 2-6), First Law World 4-6 (Audible's 1-3 taken)
                                            logging.info(f"        🔢 Series '{canon}': ABS #{existing['sequence']} -> #{s_seq} (Audible and Hardcover agree, the number is free in the library)")
                                            existing['sequence'] = s_seq
                                        elif lib_ok_ and re.fullmatch(r'\d+(?:\.\d+)?', str(s_seq)) and (fq_ := re.match(r'^(?:book\s*)?(\d+(?:\.\d+)?)\s+-\s+',
                                                str(item_data.get('relPath') or '').replace('\\', '/').split('/')[-1], re.I)) and strip_lead0(fq_.group(1)) == strip_lead0(str(s_seq)):
                                            # audit 2026-11-28 ('The Emperor's Soul': ABS #0, its folder '02 - ...' and Audible #2): the folder number and
                                            # Audible agree - the ABS number is no own numbering
                                            logging.info(f"        🔢 Series '{canon}': ABS #{existing['sequence']} -> #{s_seq} (the book folder and Audible agree)")
                                            existing['sequence'] = s_seq
                                        elif lib_ok_ and ver and (sub_ := re.fullmatch(r'(\d+)\.(\d+)', str(s_seq).strip())) and re.fullmatch(r'\d+', str(existing['sequence']).strip()) \
                                                and not SEQ_TITLES.get((lib_id, str(existing['name']).strip().lower(), str(s_seq).strip())) \
                                                and sum(1 for k_ in list(SEQ_TITLES) if isinstance(k_, tuple) and len(k_) == 3 and k_[0] == lib_id
                                                        and k_[1] == str(existing['name']).strip().lower() and re.fullmatch(re.escape(sub_.group(1)) + r'\.\d+', str(k_[2]))) >= 2:
                                            # loop 2026-11-29 ('Ascendance of a Bookworm: Part 1, Volume 3' #3, volumes 1 and 2 #1.1 / #1.2 like Audible):
                                            # the series' other volumes use Audible's part numbering - this one follows (the number is free)
                                            logging.info(f"        🔢 Series '{canon}': ABS #{existing['sequence']} -> #{s_seq} (the series' other volumes use Audible's numbering #{sub_.group(1)}.x)")
                                            existing['sequence'] = s_seq
                                        else:
                                            logging.info(f"        ℹ️ Series '{canon}': ABS #{existing['sequence']} vs Audible #{s_seq} (ABS kept)")
                                elif not base_list and not non_latin_script(canon):
                                    if why: logging.info(f"        🔗 Series '{s_name}' -> '{canon}' ({'alias list' if why == 'alias' else 'existing ABS series'})")
                                    new_list.append({"name": canon, "sequence": s_seq})
                                elif (ver or normalize_title_text(title) == normalize_title_text(aud_data.get('title_raw') or '')
                                      or difflib.SequenceMatcher(None, normalize_title_text(title), normalize_title_text(aud_data.get('title_raw') or '')).ratio() >= 0.93
                                      or title_similarity(title, aud_data.get('title_raw') or '') >= 0.85) \
                                        and (s_seq or ((f_u := SERIES_FACTS.get((lib_id, canon.strip().lower())) or {}).get('n', 0) >= 2
                                                       and f_u.get('numbered', 0) <= 0.25 * f_u.get('n', 0))) \
                                        and not non_latin_script(canon) and series_in_library(lib_id, canon, authors, exact=True):
                                    # an UNNUMBERED Audible series too when the library holds it for 2+ books, mostly unnumbered there = an umbrella
                                    # ('The Cosmere' on The Final Empire); never into a numbered series (Witchwood Crown is no 'Memory, Sorrow & Thorn' #1)
                                    # user rule 2026-11-08: a series of THIS recording that already exists in the library for this author
                                    # is added although the book has other series (Way of Kings back into 'The Stormlight Archive')
                                    from abs_series import covered_by_series as _cbs
                                    # F504 (round 52, Unsouled): a short name the library holds on its own books is no mere alias - added
                                    if _cbs(canon, s_seq, new_list) and not ((SERIES_FACTS.get((lib_id, canon.strip().lower())) or {}).get('n', 0)
                                                                            and re.fullmatch(r'\d+(?:\.\d+)?', str(s_seq or '').strip())):  # F512: unnumbered edition match (F486) still blocks
                                        # series loop 2026-11-15: 'Apocalypse Bringer Mynoghra' #4 next to 'Apocalypse Bringer Mynoghra: World
                                        # Conquest ...' #4 (the series task removed it again every run), 'Wax and Wayne' next to 'Mistborn, Era 2:
                                        # Wax & Wayne', 'Pre-Shannara: Word and Void' next to 'Shannara (...)' + 'The Word & The Void'
                                        logging.info(f"        ⏭️ Series '{canon}' #{s_seq} not added: the book's series already name it")
                                    else:
                                        logging.info(f"        ➕ Series '{canon}' #{s_seq}: Audible lists it and it exists in the library for this author")
                                        new_list.append({"name": canon, "sequence": s_seq})
                                else:
                                    ignored.append(f"{canon}" + (f" #{s_seq}" if s_seq else ""))
                            added = [x for x in new_list if not any(same(x['name'], b['name']) for b in base_list)]
                            if bad_fd and not added and any(same(b['name'], n) for b in base_list for n in aud_names):
                                # the book has Audible's series AND the folder series ('Camp Half-Blood Chronicles' next to 'Percy Jackson' on vol. 3 and 4):
                                # the folder series goes when the other volumes in the folder only carry Audible's series (user 2026-11-22)
                                drop_fd = [b for b in bad_fd if folder_name_only(lib_id, item_data, b['name'], aud_names)]
                                if drop_fd:
                                    logging.info(f"        🔁 Series {', '.join(repr(b['name']) for b in drop_fd)} removed (only the folder name; the other volumes "
                                                 f"in this folder only carry {', '.join(repr(b['name']) for b in base_list if any(same(b['name'], n) for n in aud_names))})")
                                    bad_fd = [b for b in bad_fd if b not in drop_fd]
                            if bad_fd and not any(series_in_library(lib_id, x['name']) for x in added):
                                new_list = [x for x in new_list if x not in added] + [dict(x) for x in bad_fd]  # Audible's series is unknown here: folder name stays
                                added, bad_fd = [], []
                            bad = bad_nl + bad_fd
                            if bad and added:
                                # realistic test 2026-11-17: Audible lists 'The Witchwood Crown' in 'Memory, Sorrow & Thorn' WITHOUT a number; the folder's
                                # '#1' (of 'The Last King of Osten Ard') made it MS&T #1 = 'The Dragonbone Chair' in this library. A series that is
                                # numbered in the library gets no borrowed number - it is not added; the folder series stays.
                                for x in list(added):
                                    f_n = SERIES_FACTS.get((lib_id, str(x['name']).strip().lower())) or {}
                                    if not x.get('sequence') and f_n.get('n', 0) >= 2 and f_n.get('numbered', 0) > 0.25 * f_n.get('n', 0):
                                        logging.info(f"        ⏭️ Series '{x['name']}' not added: Audible gives no number for this book and the library numbers this series")
                                        added.remove(x); new_list = [y for y in new_list if y is not x]
                                if not added:
                                    new_list += [dict(b) for b in bad_fd if not any(same(b['name'], y['name']) for y in new_list)]
                                    bad_fd, bad = [], bad_nl
                            if bad and added:
                                for x in added:  # Audible gave no number: keep the one of the replaced series
                                    if not x.get('sequence'): x['sequence'] = next((b['sequence'] for b in bad if b.get('sequence')), None)
                                logging.info(f"        🔁 Series {', '.join(repr(b['name']) for b in bad)} -> {', '.join(repr(x['name']) for x in added)} "
                                             f"({'not English/German' if bad_nl else 'folder name, Audible series exists in the library'})")
                                from abs_series import foreign_for_book as _ffb2
                                keep_fd = [dict(b) for b in bad_fd if not (non_latin_name(b['name']) or _ffb2(b['name'], abs_updates.get('language') or lang))
                                           and not folder_name_only(lib_id, item_data, b['name'], [x['name'] for x in added])]
                                if keep_fd:  # an English folder series is a real (sub-)series ('Disciples of the Horned One' in 'Soul Force Saga'): it stays
                                    new_list += [b for b in keep_fd if b not in new_list]
                                    logging.info(f"        ℹ️ Series {', '.join(repr(b['name']) for b in keep_fd)} kept next to it (English/German folder series)")
                            elif bad_nl and any(same(b['name'], n) for b in base_list for n in aud_names):
                                logging.info(f"        🔁 Series {', '.join(repr(b['name']) for b in bad_nl)} removed (not English/German; Audible's series is already there)")
                            elif bad_nl and base_list:  # the book has another (English/German) series: the foreign extra one simply goes
                                logging.info(f"        🔁 Series {', '.join(repr(b['name']) for b in bad_nl)} removed (not English/German; the book is in {', '.join(repr(b['name']) for b in base_list)})")
                            elif bad_nl:
                                new_list = [x for x in new_list if x not in added] + [dict(x) for x in bad_nl]
                                for b in bad_nl:
                                    logging.info(f"        ⚠️ Series '{b['name']}' is not English/German and Audible has no series for this book: review list")
                                    add_review(key, title, 'series', b['name'], 'series name is not English/German; Audible has no series for this book - please rename it in ABS')
                            if ignored:
                                logging.info(f"        ℹ️ Audible series not added (ABS already has series, or other edition): {', '.join(ignored)}")
                            same_book = (same_rec_rt and bool(abs_dur and aud_data.get('runtime_sec'))) or normalize_title_text(title) == normalize_title_text(aud_data.get('title_raw') or '')
                            aud_ser = [{'name': (s_.get('name') or '').strip(), 'sequence': s_.get('part')} for s_ in series_list
                                       if (s_.get('name') or '').strip() and not (_svar(s_['name']) - book_variant)]
                            new_list, cl_notes = series_cleanup(lib_id, item_data, new_list, aud_ser, authors, book_variant, same_book, abs_updates.get('language') or lang)
                            for n_ in cl_notes: logging.info(f"        🧹 Series {n_}")
                            if same_book and aud_data.get('subtitle_raw'):
                                # round 5 (2026-11-09): Audible's subtitle names the book's series and number ('Legend of Drizzt: Companions Codex,
                                # Book 3') while ABS has another number nobody else holds there (#100): the subtitle's number
                                for x_ in new_list:
                                    m_ = re.search(r'(?i)(?:^|:\s*|\b)' + re.escape(str(x_.get('name') or '')) + r',?\s+(?:Book|Volume|Vol\.)\s+(\d+(?:\.\d+)?)\b', aud_data['subtitle_raw'])
                                    q_ = str(x_.get('sequence') or '').strip()
                                    others_q = [_seq_num(k_[2]) for k_ in SEQ_TITLES if k_[0] == lib_id and k_[1] == str(x_.get('name') or '').lower() and k_[2] != q_ and _seq_num(k_[2]) is not None]
                                    outlier_ = bool(others_q) and _seq_num(q_) is not None and _seq_num(q_) > max(others_q) + 10  # #100 next to #1 and #2 (not a reading-order shift like Ascend Online)
                                    if m_ and q_ and outlier_ and _seq_num(q_) != float(m_.group(1)) and '-' not in q_ \
                                            and not ((SEQ_TITLES.get((lib_id, str(x_['name']).lower(), m_.group(1))) or set()) - {normalize_title_text(title) + ('|' + asin if asin else '')}):
                                        logging.info(f"        🔢 Series '{x_['name']}': ABS #{q_} -> #{m_.group(1)} (Audible's subtitle '{aud_data['subtitle_raw']}')")
                                        x_['sequence'] = m_.group(1)
                            # a number that three or more DIFFERENT books share is rescan junk ('Mushoku Tensei Web Novel' #3 on 18 books):
                            # when Audible's series of the same recording was added, the junk series goes
                            junk = [x for x in new_list if x in base_list and x.get('sequence')
                                    and junk_seq(lib_id, x['name'], x['sequence'], lang)]
                            if ver and junk and any(x not in base_list for x in new_list):
                                logging.info(f"        🔁 Series {', '.join(repr(x['name']) + ' #' + str(x['sequence']) for x in junk)} removed (number shared by 3+ different books; Audible's series added)")
                                new_list = [x for x in new_list if x not in junk]
                            _sk = lambda L: sorted((x['name'], str(x.get('sequence') or '')) for x in L)
                            if _sk(new_list) != _sk(cur_list):  # only a real change, never a mere re-ordering
                                abs_updates['series'] = new_list
                                log_updates.append("Series: " + ", ".join(f"'{x['name']}' #{x['sequence']}" for x in new_list))
                        # a junk number Audible could not replace (the series is not Audible's, e.g. a reading-order series): the number goes,
                        # the book stays in the series - a wrong number is worse than none, and the next Audible match can fill it
                        cur_s = abs_updates.get('series') if 'series' in abs_updates else [{'name': x.get('name'), 'sequence': x.get('sequence')} for x in (meta.get('series') or []) if x.get('name')]
                        def _fix_junk(x):
                            if not junk_seq(lib_id, x['name'], x.get('sequence'), lang): return x
                            # the series IS the folder of the book ('Shannara (Chronological Order)/10 - A Knight of the Word'): the folder number is the order
                            fm = re.match(r'^(?:book\s*)?(\d+(?:\.\d+)?)\s+-\s+', str(item_data.get('relPath') or '').replace('\\', '/').split('/')[-1])
                            if fm and folder_series_name(item_data, x['name']) and (strip_lead0(fm.group(1))) != str(x.get('sequence')).strip(): return dict(x, sequence=strip_lead0(fm.group(1)))
                            return dict(x, sequence=None)
                        cleared = [_fix_junk(x) for x in cur_s]
                        if cleared != cur_s:
                            logging.info(f"        🔢 Series {', '.join(repr(a['name']) + ' #' + str(a['sequence']) for a, b in zip(cur_s, cleared) if a != b)}: number held by 3+ different books - replaced by the folder number or removed")
                            abs_updates['series'] = cleared
                            log_updates.append("Series: " + ", ".join(f"'{x['name']}'" + (f" #{x['sequence']}" if x.get('sequence') else '') for x in cleared))
                    else: logging.info("        🔒 Series Update Skipped (Locked)")

                    # Proven data errors in authors (same recording only, runtime to 2 min):
                    # 1) authors and narrators SWAPPED ('Overlord, Vol. 14': author Chris Guerrero, narrator Kugane Maruyama)
                    # 2) several Audible authors glued into ONE ABS author ('JF Brink Thefirstdefier' = 'JF Brink' + 'Thefirstdefier')
                    _nk = lambda xs: sorted(name_key(str(x)) for x in xs if x)
                    from abs_series import is_role_credit as _irc, author_key as _ak0
                    _roles0 = {_ak0(n) for n in tuple(ROLE_NAMES)}
                    a_auth = [n for i, n in enumerate(aud_data.get('authors_raw') or []) if not _irc(n) and not (i > 0 and _ak0(n) in _roles0)]  # only real authors
                    a_narr = aud_data.get('narrators_raw') or []
                    exact_rec = bool(abs_dur and aud_data.get('runtime_sec') and abs(abs_dur - aud_data['runtime_sec']) <= 120)
                    same_t = normalize_title_text(title) == normalize_title_text(aud_data.get('title_raw') or '')
                    full_x = bool(authors and meta.get('narrators') and set(_nk(authors)) <= set(_nk(a_narr)) and set(_nk(meta.get('narrators'))) <= set(_nk(a_auth)))
                    if (exact_rec or same_t or full_x) and a_auth and a_narr and authors and meta.get('narrators') and _nk(authors) != _nk(a_auth) \
                            and set(_nk(authors)) & set(_nk(a_narr)) and not set(_nk(authors)) & set(_nk(a_auth)) \
                            and set(_nk(meta.get('narrators'))) & set(_nk(a_auth)):  # ABS authors = Audible narrators (none of Audible's authors), ABS narrators hold the author
                        if 'lock_authors' in tags or 'lock_narrators' in tags: logging.info("        🔒 Authors/narrators swapped, but locked")
                        else:
                            abs_updates['authors'] = [{'name': n} for n in a_auth]; abs_updates['narrators'] = list(a_narr)
                            log_updates.append(f"Authors/narrators were swapped: authors -> {a_auth}, narrators -> {a_narr}")
                    elif exact_rec and a_auth and a_narr and authors and not meta.get('narrators') and set(_nk(authors)) <= set(_nk(a_narr)) \
                            and not set(_nk(authors)) & set(_nk(a_auth)):  # no ABS narrator, the ABS author is the narrator (Of Empires and Dust)
                        if 'lock_authors' in tags or 'lock_narrators' in tags: logging.info("        🔒 Author field holds the narrator, but locked")
                        else:
                            abs_updates['authors'] = [{'name': n} for n in a_auth]; abs_updates['narrators'] = list(a_narr)
                            log_updates.append(f"Author field held the narrator: authors -> {a_auth}, narrators -> {a_narr}")
                    elif exact_rec and a_auth and a_narr and authors and meta.get('narrators') and set(_nk(authors)) <= set(_nk(a_narr)) \
                            and set(_nk(authors)) <= set(_nk(meta.get('narrators'))) and not set(_nk(authors)) & set(_nk(a_auth)):
                        # import 2026-11-27 (Space Team): file tags name the narrator as author AND as narrator - Audible lists him only as
                        # narrator of exactly this recording (runtime to 2 min) and another person as author -> Audible's authors
                        if 'lock_authors' in tags: logging.info("        🔒 Author field holds the narrator, but locked")
                        else:
                            abs_updates['authors'] = [{'name': n} for n in a_auth]
                            log_updates.append(f"Author field held the narrator: authors -> {a_auth}")
                    elif lib_ok_ and a_auth and a_narr and authors and meta.get('narrators') and 'lock_authors' not in tags \
                            and set(_nk(meta.get('narrators'))) == set(_nk(a_narr)) \
                            and (nx_ := [a_ for a_ in authors if (k_ := _nk([a_])) and k_[0] in set(_nk(a_narr)) and k_[0] not in set(_nk(a_auth))]) \
                            and set(_nk(a_auth)) <= set(_nk([a_ for a_ in authors if a_ not in nx_])):
                        # import check 2026-11-29 ('Fevered Star': the file's artist tag names Rebecca Roanhorse AND her 5 narrators - 6 authors in
                        # ABS): ABS's narrators are exactly Audible's for this book, Audible's authors are all there - the narrators that Audible
                        # does not credit as author go from the author field (an author who narrates is in Audible's authors and stays)
                        keep_ = [a_ for a_ in authors if a_ not in nx_]
                        abs_updates['authors'] = [{'name': n} for n in keep_]
                        log_updates.append(f"Authors: {nx_} are this book's narrators, not its authors (Audible: {a_auth}) -> {keep_}")
                    elif exact_rec and a_auth and authors and 'lock_authors' not in tags and aud_data.get('title_raw') \
                            and (t_auth_ := [a_ for a_ in authors if normalize_title_text(a_) == normalize_title_text(aud_data['title_raw'])]) \
                            and not set(_nk(t_auth_)) & set(_nk(a_auth)) \
                            and (set(_nk([title])) <= set(_nk(a_auth)) or set(_nk([a_ for a_ in authors if a_ not in t_auth_])) & set(_nk(a_auth))):
                        # import 2026-11-28 (Guns of Tanith): file tags with title and author swapped (title 'Dan Abnett', author 'Guns of
                        # Tanith') - same recording, an ABS author IS Audible's title and the ABS title (or another ABS author) is Audible's
                        # author -> Audible's authors (also once a run had added Audible's author next to the title-author)
                        abs_updates['authors'] = [{'name': n} for n in a_auth]
                        log_updates.append(f"Title and author were swapped: authors -> {a_auth}")
                    elif exact_rec and len(authors) == 1 and len(a_auth) >= 2 and 'lock_authors' not in tags \
                            and ''.join(_nk(authors)) in (''.join(name_key(x) for x in a_auth),
                                                          ''.join(name_key(x) for x in reversed(a_auth))):
                        abs_updates['authors'] = [{'name': n} for n in a_auth]
                        log_updates.append(f"Author '{authors[0]}' is {len(a_auth)} authors glued together: -> {a_auth}")
                    elif lib_ok_ and len(authors) >= 2 and 'lock_authors' not in tags \
                            and (px_ := [a_ for a_ in authors if publisher_credit(a_, (md_raw.get('publisher') or {}).get('name'))]) and len(px_) < len(authors):
                        # loop 2026-11-29 ('Lunatic's Landing', 'Infernal Bones': 'Portal Books' from the file tags - and in Audible's author
                        # list): the book's PUBLISHER is no author. Only a company name (Books, Press, ...) equal to Audible's publisher; the
                        # co-author step never adds such a name (co_ / co_maybe), so nothing comes back
                        keep_ = [a_ for a_ in authors if a_ not in px_]
                        abs_updates['authors'] = [{'name': n} for n in keep_]
                        log_updates.append(f"Authors: {px_} is the publisher, not an author -> {keep_}")

                    # Narrators / authors: only filled when empty
                    from abs_series import is_role_credit as _irc_n, role_base as _rb_n
                    # audit 2026-11-28: Audible credits 'Robert J. Sawyer - introduction' as narrator - the person, without the role
                    aud_narr = list(dict.fromkeys(_rb_n(n_) if _irc_n(n_) else n_ for n_ in (aud_data.get('narrators_raw') or [])))
                    if aud_narr and not meta.get('narrators') and same_rec_fill_:  # F445
                        if 'lock_narrators' in tags: logging.info(f"        🔒 Narrators Update Skipped (Locked): {aud_narr}")
                        else:
                            abs_updates['narrators'] = aud_narr
                            narr_filled_ = True  # F203: FILLED_NARR only after the write (copied from Audible: never evidence for Audible later)
                            log_updates.append(f"Narrators: -> {aud_narr}")
                    elif aud_narr and meta.get('narrators') and all(name_key(n_) in NARR_CAST_PH for n_ in meta['narrators'] if n_) \
                            and abs_dur and aud_data.get('runtime_sec') and abs(abs_dur - aud_data['runtime_sec']) <= 120 \
                            and ((ppl_ := [n_ for n_ in aud_narr if n_ and name_key(n_) not in NARR_PLACEHOLDERS])
                                 or any(n_ and name_key(n_) in NARR_CAST_PH for n_ in aud_narr)):
                        # F431 (user decision 2026-12-03): the narrator field holds only the cast placeholder ('Full Cast' from the book folder) and
                        # Audible's recording is the same (runtime to 2 min): Audible's narrator list is written; 'Full Cast' stays only when Audible
                        # names no person either. Audible's own cast credit stays in its list ('Full Cast, Philip Pullman'), spelled 'Full Cast';
                        # 'Various' next to names and single-reader placeholders go (F370 / F372)
                        new_n_ = list(dict.fromkeys('Full Cast' if name_key(n_) in ('fullcast', 'afullcast') else n_ for n_ in aud_narr
                                                    if n_ and (name_key(n_) not in NARR_PLACEHOLDERS or name_key(n_) in NARR_CAST_PH))) if ppl_ else ['Full Cast']
                        if new_n_ == list(meta['narrators']): pass
                        elif 'lock_narrators' in tags: logging.info(f"        🔒 Narrators Update Skipped (Locked): {new_n_}")
                        else:
                            abs_updates['narrators'] = new_n_
                            narr_filled_ = bool(ppl_)  # F203 / F256: names copied from Audible are no evidence for Audible later
                            log_updates.append(f"Narrators: {meta['narrators']} -> {new_n_} (placeholder; the cast of Audible's same recording)")
                    elif aud_narr and meta.get('narrators') and same_rec_rt and abs_dur and aud_data.get('runtime_sec') \
                            and abs(abs_dur - aud_data['runtime_sec']) <= 120:  # same recording (runtime to 2 min)
                        # hygiene: ABS lists the AUTHOR as narrator (file tags) while the same recording on Audible has other narrators
                        k_ = narr_keys  # joint credits per person too ('Bridget & Jake Bordeaux')
                        fn_ = folder_narrators(item_data) or []
                        ko_ = lambda xs: {''.join(sorted(re.findall(r'[a-z]+', fold_accents_s(x).lower()))) for x in xs if x}  # 'Isshiki Ichika' = 'Ichika Isshiki'
                        def typo_(a_, b_):  # 'Cliff Kurt' (ABS) vs 'Cliff Kirk' (Audible, same recording): same first name, last name one letter off
                            ta, tb = fold_accents_s(a_).lower().split(), fold_accents_s(b_).lower().split()
                            return len(ta) == len(tb) >= 2 and ta[:-1] == tb[:-1] and ta[-1] != tb[-1] and ta[-1][0] == tb[-1][0] and abs(len(ta[-1]) - len(tb[-1])) <= 1 \
                                and sum(x != y for x, y in zip(ta[-1], tb[-1])) + abs(len(ta[-1]) - len(tb[-1])) <= 2
                        if k_(meta['narrators']) and (k_(meta['narrators']) <= k_(authors) or ko_(meta['narrators']) <= ko_(authors)) and not (k_(aud_narr) & k_(authors)):
                            if 'lock_narrators' in tags: logging.info(f"        🔒 Narrators Update Skipped (Locked): {aud_narr}")
                            else:
                                abs_updates['narrators'] = aud_narr
                                narr_filled_ = True  # F203
                                log_updates.append(f"Narrators: {meta['narrators']} (= author) -> {aud_narr}")
                        elif fn_ and k_(fn_) & k_(aud_narr) and not (k_(meta['narrators']) & (k_(aud_narr) | k_(fn_))):
                            # ABS narrator belongs to ANOTHER recording (came with a wrong ASIN: Fool's Errand 'James Langton') while the book
                            # folder AND Audible's same recording (runtime 2 min) name the real one: it made the ASIN flip between rounds (2026-11-09)
                            if 'lock_narrators' in tags: logging.info(f"        🔒 Narrators Update Skipped (Locked): {aud_narr}")
                            else:
                                abs_updates['narrators'] = aud_narr
                                narr_filled_ = True  # F203
                                log_updates.append(f"Narrators: {meta['narrators']} -> {aud_narr} (book folder and Audible's same recording agree)")
                        elif (len(meta['narrators']) == len(aud_narr) and not (k_(meta['narrators']) & k_(aud_narr))
                              and all(any(typo_(a_, b_) for b_ in aud_narr) for a_ in meta['narrators'])) or narr_respell(meta['narrators'], aud_narr):
                            if 'lock_narrators' in tags: logging.info(f"        🔒 Narrators Update Skipped (Locked): {aud_narr}")
                            else:
                                abs_updates['narrators'] = aud_narr
                                log_updates.append(f"Narrators: {meta['narrators']} -> {aud_narr} (spelling of the same recording's narrator)")
                        elif lib_ok_ and (k_(meta['narrators']) < k_(aud_narr)) and fn_ \
                                and (miss_ := [n_ for n_ in aud_narr if not (k_([n_]) & k_(meta['narrators'])) and not re.search(r'(?i)full\s*cast', n_)]) \
                                and all(k_([n_]) & (k_(fn_) | k_(authors)) for n_ in miss_):
                            # F435 (shadow test 2026-12-03, On Writing / Holly): a missing narrator may also be the book's OWN author - the folder
                            # never names him ({Joe Hill, Owen King}), Audible's same recording does
                            # loop 2026-11-29 ('For the Emperor': ABS only Stephen Perring, Audible's same recording AND the book folder
                            # '{Stephen Perring, Penelope Rawlins, Emma Gregory}' name all three; 'Sword of Kings' without Bernard Cornwell): the
                            # missing narrators are added - only people the folder names too ('Full Cast' is never added: library convention)
                            if 'lock_narrators' in tags: logging.info(f"        🔒 Narrators Update Skipped (Locked): {aud_narr}")
                            else:
                                new_n_ = [n_ for n_ in aud_narr if not re.search(r'(?i)full\s*cast', n_)]
                                abs_updates['narrators'] = new_n_
                                log_updates.append(f"Narrators: {meta['narrators']} -> {new_n_} (the book folder and Audible's same recording name them all)")
                        elif lib_ok_ and k_(meta['narrators']) and k_(meta['narrators']) < k_(aud_narr) and len(k_(aud_narr)) >= 3 \
                                and sibling_casts629(lib_id, key, meta.get('series')):
                            # F629 (pre-embed check 2026-12-08, Illuminae: 3 of Audible's 11 names, same recording 700 / 701 min): every ABS name is
                            # in Audible's list of the same recording and the series' other volumes carry their whole Audible cast (Gemina,
                            # Obsidio) - Audible's list in the library's spellings, 'Full Cast' where Audible has it (like the siblings)
                            if 'lock_narrators' in tags: logging.info(f"        🔒 Narrators Update Skipped (Locked): {aud_narr}")
                            else:
                                new_n_ = list(dict.fromkeys('Full Cast' if name_key(n_) in ('fullcast', 'afullcast') else narrator_canonical(n_) for n_ in aud_narr
                                                            if n_ and (name_key(n_) not in NARR_PLACEHOLDERS or name_key(n_) in ('fullcast', 'afullcast'))))
                                abs_updates['narrators'] = new_n_
                                narr_filled_ = True  # F203: names copied from Audible are no evidence for Audible later
                                log_updates.append(f"Narrators: {meta['narrators']} -> {new_n_} (Audible's whole cast of the same recording, like the series' other volumes)")
                    if lib_ok_ and 'lock_narrators' not in tags and not abs_updates.get('narrators') and not meta.get('narrators') \
                            and (tn_ := tag_narrators(item_data)):
                        # loop 2026-11-29 ('Dune' {George Guidall & Davina Porter}: no narrator in ABS, Audible has only other recordings;
                        # the file's comment tag says 'Read by George Guidall & Davina Porter'): the file names its readers
                        abs_updates['narrators'] = tn_
                        log_updates.append(f"Narrators: -> {tn_} (the file's tag 'Read by ...')")
                    if 'lock_narrators' not in tags and not abs_updates.get('narrators') and meta.get('narrators'):
                        # round 4 (2026-11-09): one spelling per narrator - the library's most used one; the same person twice on a book goes
                        new_n = []
                        for n_ in meta['narrators']:
                            c_ = narrator_canonical(_rb_n(n_) if lib_ok_ and _irc_n(n_) else n_)  # 'X - introduction' -> 'X' (audit 2026-11-28)
                            if name_key(c_) in ('fullcast', 'afullcast'): c_ = 'Full Cast'  # F431: 'A Full Cast' / 'full cast' (Redwall 7) = the library's spelling
                            if not any(narr_fold(c_) == narr_fold(x_) for x_ in new_n): new_n.append(c_)
                        why_ = []
                        if lib_ok_:  # F618 (narrators loop round 1): misspelled twins, Audible's spelling, 'Various' next to names, author as narrator
                            new_n, why_ = narr_list_fix(new_n, aud_narr, authors, same_recording(abs_dur, meta['narrators'], aud_data))
                        if new_n != list(meta['narrators']):
                            abs_updates['narrators'] = new_n
                            log_updates.append(f"Narrators: {meta['narrators']} -> {new_n} ({'; '.join(why_) or 'one spelling per narrator'})")
                    if not aud_data.get('related_edition'): note_author_links(authors, aud_data)
                    aud_auth = aud_data.get('authors_raw') or []
                    from abs_series import is_role_credit, author_key as _ak
                    _roles = {_ak(n) for n in tuple(ROLE_NAMES)}  # tuple(): atomic copy, another worker may add role names meanwhile
                    from abs_series import role_base as _rb
                    ed0_ = anthology_editor(aud_auth) if lib_ok_ else None  # an anthology's editor named first is its main author (Unfettered)
                    roles_here = {_ak(_rb(n)) for n in aud_auth if is_role_credit(n)} - ({_ak(ed0_)} if ed0_ else set())  # 'Ken Liu - translator' on THIS product
                    _rt = lambda n: frozenset(re.findall(r'[a-z0-9]+', fold_accents(_rb(n or '')).lower()))
                    roles_tok_ = {_rt(n) for n in aud_auth if is_role_credit(n)} - ({_rt(ed0_)} if ed0_ else set())  # F370: 'Mitz Mitz Vah' = 'Mitz Vah - illustrator'
                    # F74: the same list WITH role names elsewhere (Stephen King's forewords) - they can only become a co-author through this
                    # book's Hardcover entry (co_late[2]), never through the direct path below
                    aud_auth_r_ = ([ed0_] if ed0_ else []) + [n for n in aud_auth if not is_role_credit(n)]
                    aud_auth = ([ed0_] if ed0_ else []) + [n for i, n in enumerate(aud_auth) if not is_role_credit(n) and not (i > 0 and _ak(n) in _roles)]  # only real authors
                    if roles_here and authors and 'lock_authors' not in tags and not abs_updates.get('authors'):
                        keep_ = [a_ for a_ in authors if _ak(a_) not in roles_here and _rt(a_) not in roles_tok_]  # F370: word set too (order / doubled word)
                        if keep_ and len(keep_) < len(authors) and {_ak(a_) for a_ in keep_} & {_ak(n) for n in aud_auth}:
                            # Audible credits this person with a ROLE on exactly this product (The Three-Body Problem: ABS 'Ken Liu, Cixin Liu',
                            # Audible 'Cixin Liu, Ken Liu - translator'); a real author stays and agrees with Audible
                            abs_updates['authors'] = [{'name': a_} for a_ in keep_]
                            log_updates.append(f"Authors: {authors} -> {keep_} (Audible lists {', '.join(a_ for a_ in authors if a_ not in keep_)} with a role)")
                    if lib_ok_ and aud_auth and authors and 'lock_authors' not in tags and not abs_updates.get('authors') \
                            and (split_ := joined_authors_split(authors, aud_auth, (meta.get('narrators') or []) + list(aud_data.get('narrators_raw') or []))):
                        # import 2026-12-02 ('How to Steal a Dragon's Sword': ABS author 'Cressida Cowell/David Tennant' from the file tag):
                        # names joined with '/' or ';' are split; a part that is the book's narrator goes, the rest must be Audible's authors
                        abs_updates['authors'] = [{'name': n} for n in split_]
                        log_updates.append(f"Authors: {authors} -> {split_} (names joined in one field split; narrators are no authors)")
                    if lib_ok_ and aud_auth and authors and 'lock_authors' not in tags and not abs_updates.get('authors') \
                            and str(aud_data.get('asin') or '').upper() == str(asin or '').upper() and not aud_data.get('related_edition') \
                            and (sp_ := audible_author_spelling(authors, aud_auth, str(item_data.get('relPath') or '').replace('\\', '/').split('/')[0])):
                        # F621 (authors loop round 1, Birth of the Witch 'Nora Roberst', The Quantum Garden 'Derek Kunsken'): one letter off / no
                        # accents vs Audible's author of THIS product, and the author folder is spelled like Audible -> Audible's spelling
                        abs_updates['authors'] = [{'name': n} for n in sp_]
                        log_updates.append(f"Authors: {authors} -> {sp_} (Audible's spelling of the same product, the author folder agrees)")
                    if aud_auth and not authors:
                        if 'lock_authors' in tags: logging.info(f"        🔒 Authors Update Skipped (Locked): {aud_auth}")
                        else:
                            abs_updates['authors'] = [{'name': n} for n in aud_auth]
                            log_updates.append(f"Authors: -> {aud_auth}")
                    elif aud_auth and authors:
                        abs_norm = {_k_ for a in authors if a and (_k_ := name_key(a))}
                        for an in aud_auth:
                            if name_key(an) not in abs_norm and match_author(authors, an):
                                AUTHOR_NOTES.append({'title': title, 'abs': authors, 'audible': an})
                                logging.info(f"        ℹ️ Author spelling differs: ABS {authors} vs Audible '{an}' (not changed, listed in report)")
                        # user 2026-11-15: a real CO-AUTHOR Audible lists for the same recording is added (Dakota Krout on Artorian's Archives,
                        # Brandon Sanderson on A Memory of Light). Only a person who writes books of their own in this library (no pen name
                        # of the same writer: 'Travis Deverell' = Shirtaloon, 'puddles4263' = Noret Flood), no role, no publisher
                        co_ = [an for an in aud_auth if name_key(an) not in abs_norm and not match_author(authors, an)
                               and name_key(an) not in {name_key(x) for x in user_dropped(key, 'authors')}  # F379: an author you removed
                               and SOLO_AUTHORS.get(name_key(an), 0) >= 1 and 2 <= len(an.split()) <= 4
                               and not re.search(r'(?i)\d|\b(?:books|publishing|press|studios?|media|audio|entertainment|llc|inc)\b', an)]
                        co_maybe = [an for an in dict.fromkeys(aud_auth_r_) if name_key(an) not in abs_norm and not match_author(authors, an)
                                    and an not in co_ and 2 <= len(an.split()) <= 4
                                    and not re.search(r'(?i)\d|\b(?:books|publishing|press|studios?|media|audio|entertainment|llc|inc)\b', an)]
                        ser_auth_ = set().union(*[SERIES_AUTHORS.get((lib_id, str(x.get('name') or '').strip().lower()), set()) for x in meta.get('series') or []]) \
                            if meta.get('series') else set()
                        co_ser_ok = lambda names_: bool(lib_ok_ and names_ and not lang_conflict and ser_auth_
                                                        and all(name_key(an) in ser_auth_ for an in names_)
                                                        and title_sim_head(title, aud_data.get('title_raw') or '') >= 0.9)
                        co_series_ = co_ser_ok([an for an in co_maybe if not is_role_name(an)])  # F74: role names (only via Hardcover) do not decide
                        # loop 2026-11-29 ('Lucifer's Hammer' without Jerry Pournelle: same narrator, 3.5 min off - same_recording wants 2 min):
                        # authors belong to the book - the same narrator, the title and a runtime within 5 min are enough for a co-author
                        _nn = lambda xs: {_k_ for x in (xs or []) if x and (_k_ := name_key(x))}
                        co_close_ = bool(lib_ok_ and abs_dur and aud_data.get('runtime_sec') and abs(abs_dur - aud_data['runtime_sec']) <= 300
                                         and _nn(meta.get('narrators')) & _nn(aud_data.get('narrators_raw'))
                                         and title_sim_head(title, aud_data.get('title_raw') or '') >= 0.9)
                        if co_maybe and not co_ and 'lock_authors' not in tags and (same_recording(abs_dur, meta.get('narrators'), aud_data) or co_series_ or co_close_):
                            # import 2026-11-28 ('Dragons of Autumn Twilight': Weis only, Audible 'Margaret Weis, Tracy Hickman', file 26 min off):
                            # authors belong to the BOOK - another recording of it still names them when the co-author is already credited on
                            # another book of the same series in the library (Dragons of Spring Dawning)
                            # user 2026-11-24 ('extrem viele Bücher' on the review list, 90 of them): a co-author Audible lists for exactly this
                            # recording is ADDED, also without own books here and also when it may be a pen name ('wenn sie wichtig genug sind
                            # um auf dem cover zu stehen'). Never a translator / illustrator / editor: names credited with such a role (on
                            # Audible or Hardcover) stay out; the write waits for this book's Hardcover check, which may name such a role.
                            role_ = [an for an in co_maybe if is_role_name(an)]
                            if role_: logging.info(f"        ℹ️ Not added as author yet: {', '.join(role_)} (credited as translator / illustrator / editor elsewhere - only this book's Hardcover entry naming them author adds them)")
                            # loop 2026-11-30 (F74): a role name elsewhere (Stephen King's forewords) can be a real co-author of THIS book (Road Rage,
                            # In the Tall Grass) - kept as a third list, added only when this book's Hardcover entry credits them as 'Author'
                            co_late = ([a_ for a_ in dict.fromkeys(aud_auth_r_) if a_ in co_maybe or match_author(authors, a_)], [an for an in co_maybe if an not in role_], role_)
                        if co_ and 'lock_authors' not in tags and not abs_updates.get('authors') \
                                and (same_recording(abs_dur, meta.get('narrators'), aud_data) or co_ser_ok(co_) or co_close_) \
                                and all(len(a_.split()) >= 2 for a_ in authors):  # F387 (round 28): the 'Lucifer's Hammer' rule (co_close_) here too  # Towers of Midnight + Brandon Sanderson (another recording, 2026-11-28)
                            order_ = [a_ for a_ in aud_auth if a_ in co_ or match_author(authors, a_)]
                            lead_ = editor_lead(authors, order_, aud_data.get('authors_raw')) if lib_ok_ else []
                            new_a = lead_ + [next((a_ for a_ in authors if match_author([a_], b_)), b_) for b_ in order_] \
                                + [a_ for a_ in authors if a_ not in lead_ and not any(match_author([a_], b_) for b_ in order_)]
                            abs_updates['authors'] = [{'name': n_} for n_ in dict.fromkeys(new_a)]
                            log_updates.append(f"Authors: {authors} -> {list(dict.fromkeys(new_a))} (co-author on Audible, writes own books in the library)")
                        ko2_ = lambda n_: ''.join(sorted(re.findall(r'[a-z]+', fold_accents_s(n_).lower())))
                        ko3_ = lambda n_: ''.join(sorted(re.findall(r'[a-z]+', fold_translit(n_).lower())))  # F432: 'Machmueller' = 'Machmüller'
                        if new_book and 'lock_authors' not in tags and not abs_updates.get('authors') and len(authors) == len(aud_auth) \
                                and verified_recording(abs_dur, meta.get('narrators'), authors, aud_data) and (
                                    (any(re.search(r'[^\x00-ɏ]', a_) for a_ in authors) and not any(re.search(r'[^\x00-ɏ]', a_) for a_ in aud_auth))
                                    or ({ko2_(a_) for a_ in authors} == {ko2_(a_) for a_ in aud_auth} and _nk(authors) != _nk(aud_auth))
                                    or ({ko3_(a_) for a_ in authors} == {ko3_(a_) for a_ in aud_auth} and _nk(authors) != _nk(aud_auth))):
                            # user 2026-11-15 (Berserk of Gluttony): a NEW book's author in another script ('一色一凛') or with first and last
                            # name swapped ('Isshiki Ichika') -> Audible's spelling of the same recording (kept the series from merging)
                            abs_updates['authors'] = [{'name': n_} for n_ in aud_auth]
                            log_updates.append(f"Authors: {authors} -> {aud_auth} (new book: Audible's spelling of the same recording)")
                        elif new_book and 'lock_authors' not in tags and not abs_updates.get('authors') and len(authors) > len(aud_auth) \
                                and verified_recording(abs_dur, meta.get('narrators'), authors, aud_data) \
                                and all(any(match_author([a_], b_) for a_ in authors) for b_ in aud_auth) \
                                and not any(any(match_author([a_], b_) for b_ in aud_auth_r_) and not any(match_author([a_], b_) for b_ in aud_auth)
                                            and (not meta.get('series') or any(
                                                (nb_ := int((SERIES_FACTS.get((lib_id, (sk3_ := str(x.get('name') or '').strip().lower()))) or {}).get('n', 0) or 0)) <= 1
                                                or (SERIES_AUTHOR_N.get((lib_id, sk3_, name_key(a_)), 0) - 1) * 2 > nb_ - 1  # F386: a majority of the OTHER books
                                                for x in meta.get('series') or [])) for a_ in authors) \
                                and not any(not is_role_name(a_) and not any(match_author([a_], b_) for b_ in aud_auth) and any(
                                    (n_ := SERIES_AUTHOR_N.get((lib_id, (sk_ := str(x.get('name') or '').strip().lower()), name_key(a_)), 0)) >= 2
                                    and n_ * 2 > int((SERIES_FACTS.get((lib_id, sk_)) or {}).get('n', 0) or 0) for x in meta.get('series') or [])
                                    for a_ in authors):  # co-author of more than half of the series' books (an illustrator on 4 of 20 Slime volumes is not)
                            # F312 (parallel review round 6): not when an extra name co-authors OTHER books of the same series (Galactic Breach lost
                            # Christopher Hopper, co-author of all 12 other Ruins of the Galaxy books) - only file-tag illustrators / translators go
                            # quick run 2026-11-15: file tags add the illustrator / translator ('Shirabii', 'Roman Lempert - translator',
                            # 'Taishi - Translator - translator') - every Audible author is there, the extra names are no author of this recording
                            abs_updates['authors'] = [{'name': next((a_ for a_ in authors if match_author([a_], b_)), b_)} for b_ in aud_auth]
                            log_updates.append(f"Authors: {authors} -> {[x['name'] for x in abs_updates['authors']]} (new book: names Audible does not list as authors of this recording)")
                        if not abs_updates.get('authors') and not match_author(authors, ', '.join(aud_auth)) and not any(re.search(r'[^\x00-ɏ]', a_) for a_ in aud_auth) \
                                and 'lock_authors' not in tags and same_recording(abs_dur, meta.get('narrators'), aud_data):
                            # same recording (runtime 2 min + narrator), but NO author in common ('War of the Spider Queen' books by Thomas M.
                            # Reid & co. listed under the series editor R.A. Salvatore): a person is never replaced automatically -> review list
                            add_review(key, title, 'authors', ', '.join(aud_auth), f"Audible names other authors for the same recording (ABS: {', '.join(authors)})",
                                       ctx={'authors': list(aud_auth)})  # F511: accept writes this list ('Robert Downey, Jr.' is ONE author)
                            logging.info(f"        ⚠️ Authors: ABS {authors} vs Audible {aud_auth} for the same recording: review list")
                    # Explicit: only ever set to True when Audible marks the product as adult
                    if aud_data.get('adult') and not meta.get('explicit'):
                        if 'lock_explicit' in tags: logging.info("        🔒 Explicit Update Skipped (Locked)")
                        else:
                            abs_updates['explicit'] = True
                            log_updates.append("Explicit: False -> True")

                    # The user confirmed (review list) an ASIN of ANOTHER book for this file (The New World -> 'Paladin of the New World 1',
                    # same runtime + narrator): the ABS metadata belongs to the other book, so the identity comes from Audible - title,
                    # authors, series (replaced, not added), narrators. Lock tags respected. (2026-11-09: author and old series had stayed)
                    id_switch = bool(ov.get('identity') and ov.get('asin') == asin and aud_data.get('title_raw') and abs_dur and aud_data.get('runtime_sec')
                                     and abs(abs_dur - aud_data['runtime_sec']) <= 120)
                    # ONCE per book (dry run 2026-11-15: it replaced the series every run and removed 'Kyralia Universe #4' that the library
                    # task had added to The Ambassador's Mission - a ping-pong); afterwards the normal rules apply. A book whose description
                    # was already replaced by the identity rule (IDENTITY_DESC) had it applied before this marker existed.
                    if id_switch and key not in IDENTITY_META and key not in IDENTITY_DESC:
                        id_mark_ = True  # F496 (round 47): the marker is saved only after the identity write succeeded (below)
                        # F434 (shadow test 2026-12-03, Tanya 10/14 got the illustrator Shinobu Shinotsuki): role names learned elsewhere go like
                        # in Audible's author list above (never the first credit)
                        id_aut = [n for i_, n in enumerate(aud_data.get('authors_raw') or []) if not is_role_credit(n) and not (i_ > 0 and _ak(n) in _roles)]
                        id_ser = [{'name': canonical_series(lib_id, (x.get('name') or '').strip(), id_aut)[0], 'sequence': aud_part(x.get('part'))}
                                  for x in (md_raw.get('series') or []) if (x.get('name') or '').strip()]
                        for fld, val, lk in (('title', aud_data['title_raw'], 'lock_title'), ('subtitle', aud_data.get('subtitle_raw'), 'lock_title'),
                                             ('authors', [{'name': n} for n in id_aut], 'lock_authors'), ('series', id_ser, 'lock_series'),
                                             ('narrators', aud_data.get('narrators_raw') or [], 'lock_narrators')):
                            cur_v = meta.get(fld)
                            same_v = (sorted(str((x.get('name') if isinstance(x, dict) else x) or '').lower() for x in cur_v or []) ==
                                      sorted(str((x.get('name') if isinstance(x, dict) else x) or '').lower() for x in val or [])) if isinstance(val, list) else (cur_v or '') == (val or '')
                            if fld == 'series' and isinstance(val, list):
                                same_v = sorted((x.get('name'), str(x.get('sequence') or '')) for x in cur_v or []) == sorted((x['name'], str(x['sequence'] or '')) for x in val)
                            if fld == 'subtitle':
                                # F451 (shadow test 2026-12-03 P5): a subtitle this run already decided stays; Audible's goes through the
                                # label / marketing checks (The Two Week Curse got 'A Military Portal Fantasy LitRPG Series' back, F170)
                                if 'subtitle' in abs_updates: continue
                                val = identity_subtitle(val, id_ser, meta.get('language') or lang, ((aud_data.get('meta_raw') or {}).get('series') or []))
                                same_v = (cur_v or '') == (val or '')
                                if not val and cur_v and not same_v and lk not in tags:
                                    # F500 (round 50): the old book's subtitle goes when the confirmed book has none (file-tag guard below still applies)
                                    abs_updates['subtitle'] = ''; log_updates.append("Subtitle: -> '' (the confirmed book has no subtitle)"); continue
                            if not val or same_v: continue
                            if lk in tags: logging.info(f"        🔒 {fld.capitalize()} not replaced (locked)"); continue
                            abs_updates[fld] = val
                            log_updates.append(f"{fld.capitalize()}: -> {val if not isinstance(val, list) else ', '.join((x.get('name') + (' #' + str(x['sequence']) if x.get('sequence') else '')) if isinstance(x, dict) else x for x in val)} (ASIN confirmed by you: another book)")
                        if str(meta.get('isbn') or '').strip() and 'lock_isbn' not in tags and 'isbn' not in abs_updates:
                            # the old book's ISBN (Orb of Cairado's 9798331989484 on The Ambassador's Mission, 2026-11-10) or its ASIN in
                            # the ISBN field (The New World 'B0C71XXX3Q'): it belongs to the other book
                            abs_updates['isbn'] = ''
                            log_updates.append(f"ISBN: '{meta.get('isbn')}' -> '' (belongs to the other book)")
                        # publisher, year and genres of the other book stayed (Ambassador's Mission kept 2026, Tantor Media and the
                        # Orb's 'Novella', 'Steampunk' genres, 2026-11-10): replaced by the confirmed recording's values
                        id_pub = ((md_raw.get('publisher') or {}).get('name') or '').strip()
                        id_year = parse_release_year(md_raw.get('releaseDate'))
                        id_gen = [g for g in dict.fromkeys(map_genre(c.get('name'), aud_data.get('domain')) for c in (md_raw.get('categories') or []) if c.get('name')) if g]
                        # F451 (shadow test 2026-12-03 P5): Audible's raw category names replaced the genres the book step had just rebuilt - The
                        # Two Week Curse (2019) got Classics and lost LitRPG, Tanya the Evil 10 / 14 lost Fantasy + Light Novel (then the light-novel
                        # year rule failed). The other book's genres are replaced by the SAME rebuild (hint genres, ladders, Classics cutoff, your drops)
                        from abs_series import genre_hints as _gh451, rebuild_genres as _rg451, modern_book as _mb451, canonical_genre as _cg451, genre_key as _gk451
                        lads451_ = md_raw.get('ladders') or []
                        hcv451_ = GENRE_HC.get(key) or (HC_CACHE.get(key) or {}).get('gv')
                        hint451_ = _gh451([aud_data.get('title_raw'), aud_data.get('subtitle_raw')] + [x['name'] for x in id_ser], aud_data.get('summary'),
                                          id_pub or meta.get('publisher'), hcv451_, lads451_, [], numbered=bool(md_raw.get('series')))
                        drop451_ = set(GENRE_SERIES_DROPS.get(key) or ()) | user_dropped(key, 'genres') \
                            | ({'classics'} if _mb451(abs_updates.get('publishedYear') or id_year or meta.get('publishedYear')) else set())
                        hint451_ = [g_ for g_ in hint451_ if _gk451(g_) not in drop451_]
                        if lads451_: id_gen = _rg451(hint451_, lads451_, GENRE_MAX or 6, drop451_, hcv451_)
                        else: id_gen = [g_ for g_ in dict.fromkeys(hint451_ + [_cg451(x) for x in id_gen if x]) if g_ and _gk451(g_) not in drop451_]
                        g_run451_ = abs_updates.get('genres', meta.get('genres')) or []
                        if id_gen and sorted(_gk451(x) for x in id_gen) == sorted(_gk451(x) for x in g_run451_ if isinstance(x, str)): id_gen = []
                        cur_y_ = re.match(r'\s*(\d{4})', str(meta.get('publishedYear') or ''))
                        for fld, val, lk in (('publisher', id_pub, 'lock_publisher'),
                                             # audit 2026-11-28 (Neuromancer 1988 -> 2021 -> 1984 in every run): an earlier first release stays
                                             ('publishedYear', str(id_year) if id_year and not (cur_y_ and int(cur_y_.group(1)) <= int(id_year)) else None, 'lock_year'),
                                             ('genres', id_gen, 'lock_genres')):
                            if not val or val == meta.get(fld): continue
                            if fld in ('publisher', 'publishedYear') and fld in abs_updates: continue  # F451: this run's value of the same recording
                            if lk in tags: logging.info(f"        🔒 {fld} not replaced (locked)"); continue
                            abs_updates[fld] = val
                            log_updates.append(f"{fld}: {meta.get(fld)!r} -> {val!r} (ASIN confirmed by you: another book)")
                    if ('series' in abs_updates or (id_switch and 'subtitle' in abs_updates)) and not ({'lock_subtitle', 'lock_title'} & set(tags)):
                        # loop 2026-11-15: a series added in THIS run makes the subtitle a label of the book's own series ('Forgotten Realms:
                        # Transitions, Book 3' once 'Forgotten Realms: Transitions' #3 is set) - cleaned now, not one run later
                        from abs_series import clean_series_label_subtitle as _csl2
                        s_cur = abs_updates.get('subtitle', meta.get('subtitle')) or ''
                        s_new = _csl2(s_cur, abs_updates.get('series') or meta.get('series') or [], meta.get('language') or lang) if s_cur else s_cur
                        if s_new != s_cur:
                            abs_updates['subtitle'] = s_new
                            log_updates.append(f"Subtitle: '{s_cur}' -> '{s_new}' (only the series name and number)")
                    if ({'lock_subtitle', 'lock_title'} & set(tags)) and 'subtitle' in abs_updates:
                        # F492 (round 46): the lock wins BEFORE the embed decision - else the end-of-run embed cleared a locked subtitle
                        abs_updates.pop('subtitle'); log_updates[:] = [x for x in log_updates if not x.startswith('Subtitle:')]
                    if 'subtitle' in abs_updates and not abs_updates['subtitle'] and meta.get('subtitle') and file_tag_subtitle(item_data) \
                            and embed_clears_subtitle(key, item_data, abs_updates.get('asin') or asin):
                        # user decision 2026-12-06 (EMBED_NEW_BOOKS): a new book on the cache gets its metadata embedded at the end of this
                        # run - the file's subtitle tag is overwritten, so the wrong subtitle is cleared now instead of kept (never embedded)
                        logging.info("        🏷️ Subtitle cleared although the audio file has it as tag: the file gets the metadata embedded after this run")
                    elif 'subtitle' in abs_updates and not abs_updates['subtitle'] and meta.get('subtitle') and file_tag_subtitle(item_data):
                        # audit 2026-11-16: ABS fills an EMPTY subtitle from the audio file's subtitle tag at every library scan (every 30 min):
                        # the same 41 subtitles were cleared in every run and back 15 min later - an empty subtitle cannot stick, keep it
                        abs_updates.pop('subtitle'); log_updates[:] = [x for x in log_updates if not x.startswith('Subtitle:')]
                        logging.info("        ℹ️ Subtitle not cleared: the audio file has it as tag, ABS's scan would restore it")
                        # review 2026-12-06: the kept subtitle is a value abs_ratings found wrong - never embedded in this run (a review entry
                        # swept later in the run would otherwise let it into the file); a later quick run decides again
                        with IO_LOCK: EMBED_JOBS.setdefault(key, {})['kept_subtitle'] = True
                    if 'lock_subtitle' in tags and 'subtitle' in abs_updates:
                        # F204 (parallel review round 2, 2026-12-02): four subtitle rules checked only lock_title
                        abs_updates.pop('subtitle'); log_updates[:] = [x for x in log_updates if not x.startswith('Subtitle:')]
                    if 'series' in abs_updates and (k636_ := without_user_dropped_series(key, abs_updates['series'], meta.get('series'))) != abs_updates['series']:
                        # F636 (user 2026-12-09, 'Hoid's Travails' on The Fires of December): a series you removed is never added again
                        # (the folder rule re-added it from the folder name); one the book still holds is not touched
                        logging.info(f"        ⏭️ Series not added (you removed it): {', '.join(sorted({x['name'] for x in abs_updates['series'] if x not in k636_}))}")
                        log_updates[:] = [x for x in log_updates if not x.startswith('Series:')]
                        cur636_ = [(x.get('name'), str(x.get('sequence') or '')) for x in (meta.get('series') or []) if x.get('name')]
                        if [(x['name'], str(x.get('sequence') or '')) for x in k636_] == cur636_: abs_updates.pop('series')
                        else:
                            abs_updates['series'] = k636_
                            log_updates.append("Series: " + (", ".join(f"'{x['name']}'" + (f" #{x['sequence']}" if x.get('sequence') else '') for x in k636_) or '(none)'))
                    meta_ok_ = True
                    if abs_updates:
                        logging.info(f"        🛠️ Meta Updates{' (DRY_RUN, not saved)' if DRY_RUN else ''}:")
                        for upd in log_updates: logging.info(f"          -> {upd}")
                        wr_ = {}
                        meta_ok_ = abs_update(iid, key, title, abs_updates, meta, 'audible_meta', written=wr_)
                        if meta_ok_:
                            stats['meta_updated'] += 1
                            # F201 (parallel review round 2): later writes (Hardcover year / genres, ISBN, language) compared against and journaled
                            # the PRE-run values - an undo restored the wrong value, undone genres came back via 'g_now'
                            import copy as _copy
                            # F256 (parallel review round 4): narrators just COPIED from Audible would prove 'same recording' against
                            # themselves (description replacement, audio ISBN) - they stay out of meta
                            meta.update(_copy.deepcopy({k_: v_ for k_, v_ in wr_.items() if not (k_ == 'narrators' and narr_filled_)}))
                            if 'narrators' in wr_ and narr_filled_:
                                with IO_LOCK: FILLED_NARR.add(key)  # F203: only narrators really written
                    else: logging.info("        ✅ No metadata updates necessary.")
                    if meta_ok_ and id_mark_ and not DRY_RUN:  # F496: also when nothing was left to write
                        with IO_LOCK: IDENTITY_META.add(key); rw_json(IDENTITY_META_FILE, sorted(IDENTITY_META))
                    if asin and not aud_data.get('related_edition') and meta_ok_:
                        # F202 (parallel review round 2): a failed / refused write ended the new-book rules for good
                        with IO_LOCK: NEW_PENDING.discard(key)  # matched and synced once: the new-book rules end

                    # Cover: set when ABS has none; REPLACED when the book is verified as the same recording (runtime ±2 min + narrator,
                    # or an ASIN confirmed by this run's search + runtime ±2 min). cover_state.json avoids re-uploading the same cover every run.
                    has_cover = bool((item_data.get('media') or {}).get('coverPath'))
                    if has_cover and key in COVER_RETRY and not DRY_RUN and not (COVER_RETRY.get(key) or {}).get('replace'):
                        with IO_LOCK: COVER_RETRY.pop(key, None)  # the book has a cover now (set elsewhere): nothing to retry
                    rt_exact = bool(abs_dur and aud_data.get('runtime_sec') and abs(abs_dur - aud_data['runtime_sec']) <= 120)
                    cover_verified = (same_recording(abs_dur, meta.get('narrators'), aud_data) and key not in FILLED_NARR) or (asin_from_search and rt_exact) \
                        or id_switch \
                        or (new_book and not lang_conflict and verified_recording(abs_dur, meta.get('narrators'), authors, aud_data)
                            and (asin_from_search or 'title' in abs_updates or title_similarity(clean_title(title), clean_title(aud_data.get('title_raw') or '')) >= 0.85))
                    # (id_switch: confirmed other book - the old cover shows it; new book without narrator tag: runtime + author + title, 2026-11-15)
                    # user 2026-11-28 ('1922', file 3 min off Audible: metadata synced, the old cover stayed): "if the book is the right one,
                    # just change it" - a recently added book takes the cover of the ASIN its metadata came from (not another edition / language)
                    cover_ok_ = cover_verified or bool(lib_ok_ and asin and not lang_conflict and not aud_data.get('related_edition'))
                    # F516: a replacement an earlier run had decided (verified then) but ABS could not download - same ASIN, retried
                    cr_ = COVER_RETRY.get(key) or {}
                    if cr_.get('replace'):
                        try: cr_age_ = (datetime.now(timezone.utc) - datetime.fromisoformat(cr_.get('ts'))).total_seconds()
                        except (TypeError, ValueError): cr_age_ = 1e9
                        # F518 (round 58): only within 24 h and for the cover the book had then - a cover set since (by you) is never replaced
                        cp_now_ = (item_data.get('media') or {}).get('coverPath')
                        moved_ = cr_.get('moved') and str(cp_now_ or '').startswith(f'/metadata/items/{iid}/')  # F534
                        if cr_age_ > 86400 or (cr_.get('cover') != cp_now_ and not moved_) or cover_undone(key):
                            if not DRY_RUN:
                                with IO_LOCK: COVER_RETRY.pop(key, None)
                        elif not cover_ok_ and cr_.get('asin') == asin and not lang_conflict:
                            cover_ok_ = True
                    if aud_data.get('cover_url') and has_cover and UPDATE_COVERS and not cover_ok_ and new_book and COVER_STATE.get(iid) != cover_token(asin):
                        logging.info("        🖼️ Cover kept: the recording is not verified (runtime ±2 min + narrator, or author and title without a narrator)")
                    # user 2026-11-22 ('Battle of the Labyrinth': runtime 6.6 min off, so no cover at all): a book WITHOUT a cover takes the cover of
                    # every ASIN the match accepted (good enough for ratings and metadata). Replacing: strict for the library, the accepted ASIN for recent books (above).
                    fill_ok = bool(asin) and not aud_data.get('related_edition')
                    if aud_data.get('cover_url') and not has_cover and FILL_COVERS and not lang_conflict and not fill_ok:
                        logging.info(f"        🖼️ No cover set: {'only another edition matched' if aud_data.get('related_edition') else 'no accepted ASIN'}")
                    if aud_data.get('cover_url') and not lang_conflict and ((FILL_COVERS and not has_cover and fill_ok) or
                                                                            (cover_ok_ and (UPDATE_COVERS or id_switch) and has_cover and cover_due(iid, asin))):
                        if 'lock_cover' in tags: logging.info("        🔒 Cover Update Skipped (Locked)")
                        elif not has_cover and cover_undone(key): logging.info("        ↩️ Cover not set: you undid this book's cover before")  # F351
                        elif cover_used := next((u for u in dict.fromkeys(filter(None, (aud_data['cover_url'], aud_data.get('cover_url_small'))))
                                                 if abs_set_cover(iid, key, title, u, 'audible_cover' if not has_cover else 'audible_cover_verified', replace=has_cover,
                                                                  fallback=u == aud_data['cover_url'] and bool(aud_data.get('cover_url_small')) and aud_data['cover_url_small'] != u)), None):
                            stats['cover_added'] += 1
                            # F351: only the original size is '@orig' - the 1215 px fallback was never upgraded (6 books)
                            COVER_STATE[iid] = cover_token(asin) if cover_used == aud_data['cover_url'] else f"{asin}@small:{datetime.now().date().isoformat()}"
                            if not DRY_RUN:
                                with IO_LOCK: COVER_RETRY.pop(key, None)
                            logging.info(f"        🖼️ Cover {'would be ' if DRY_RUN else ''}{'replaced (verified book)' if has_cover else 'set'} from Audible: {cover_used}")
                        elif not DRY_RUN:
                            # F516 (user 2026-12-06, 'A Time of Courage': ABS timed out on Amazon on 12-05, 9 verified books kept the worse file cover):
                            # a failed REPLACEMENT is retried too ('replace' - quick mode retries books that have a cover only for it)
                            with IO_LOCK:
                                n_ = int((COVER_RETRY.get(key) or {}).get('n', 0)) + 1
                                COVER_RETRY[key] = {'n': n_, 'ts': datetime.now(timezone.utc).isoformat(timespec='seconds'), 'replace': has_cover, 'asin': asin,
                                                   'cover': (item_data.get('media') or {}).get('coverPath')}
                            logging.info(f"        🔁 Cover download failed (try {n_}): quick mode retries it" + (" later" if (n_ < 8 or not has_cover) else " no more (24 h of tries) - the next regular check does"))

                    # Chapters (user 2026-11-10): Audible's chapters for poorly chaptered files of the SAME recording, only when they fit reliably
                    chs0_ = (item_data.get('media') or {}).get('chapters') or []
                    if lib_ok_ and chs0_ and 'lock_chapters' not in tags and any(re.search(r'[\x00-\x1f\x7f]', str(c.get('title') or '')) for c in chs0_):
                        # audit 2026-11-28: 31 books carry tabs / line breaks in their chapter titles (from the files) - same times, clean titles
                        if abs_set_chapters(iid, key, title, [dict(c) for c in chs0_], chs0_, 'chapter_titles_cleaned'):
                            logging.info(f"        🧹 Chapter titles cleaned (control characters){' (DRY_RUN)' if DRY_RUN else ''}")
                    if MATCH_CHAPTERS and len(chs0_) <= 1 and 'lock_chapters' not in tags and not (cover_verified and not lang_conflict and asin and not aud_data.get('related_edition')):
                        # a book WITHOUT chapters whose recording is not verified: only the file's pauses can prove that Audible's chapter
                        # structure belongs to it (2026-11-25); otherwise -> review list (user 2026-11-10)
                        a_ok_, a_why_ = False, None
                        if asin and not lang_conflict and not aud_data.get('related_edition') and abs_dur and (ach_ := audible_chapters(asin, aud_data.get('domain'))):
                            a_ok_, a_why_ = audio_chapters(iid, key, title, item_data, chs0_, abs_dur, ach_)
                            if a_ok_: stats['chapters'] += 1; ch_done_ = True
                            else: logging.info(f"        ℹ️ Audible's chapters not taken: recording not verified; pauses: {a_why_}")
                        if not a_ok_ and a_why_ == 'the audio file cannot be read here' and __import__('chapter_audio').cache_only():
                            # F409 (F404 review): by day the pauses are not read (cache only) - the night run decides; no review entry (the
                            # chain reads a 'chapters' entry of a book with ASIN as a download order)
                            logging.info("        ℹ️ Chapters: pauses are read at night only - decided by the next night run")
                        elif not a_ok_:
                            add_review(key, title, 'chapters', 'no chapters' if not chs0_ else 'a single chapter',
                                       "the book has no chapters and Audible's could not be matched (recording not verified) - add them in ABS (Edit > Chapters)")
                    elif MATCH_CHAPTERS and 1 < len(chs0_) < 8 and 'lock_chapters' not in tags and not cover_verified and asin and not lang_conflict \
                            and not aud_data.get('related_edition') and abs_dur and (p_ := chapters_poor(chs0_, abs_dur)) \
                            and (ach_ := audible_chapters(asin, aud_data.get('domain'))):
                        # 2026-11-26 ('Xenocide' {Full Cast}: 3 file parts in 20 h, narrators filled from Audible = not verified): a few poor
                        # marks of an unverified recording - only the file's pauses can prove Audible's chapters (nothing on the list otherwise)
                        a_ok_, a_why_ = audio_chapters(iid, key, title, item_data, chs0_, abs_dur, ach_)
                        if a_ok_: stats['chapters'] += 1; ch_done_ = True
                        else: logging.info(f"        ℹ️ Audible's chapters not taken ({p_}): recording not verified; pauses: {a_why_}")
                    if MATCH_CHAPTERS and not lang_conflict and asin and not aud_data.get('related_edition') and (cover_verified or len((item_data.get('media') or {}).get('chapters') or []) >= 8):
                        abs_chs = (item_data.get('media') or {}).get('chapters') or []
                        rt_ = (aud_data or {}).get('runtime_sec')
                        if rt_ and abs_dur and abs_dur > 1.5 * rt_ and abs_dur - rt_ > 3600 and title_similarity(title, aud_data.get('title_raw') or '') >= 0.85:
                            # user 2026-11-15: Sherlock Holmes 9233 of Audible's 4317 min, '20.000 Meilen' 1908 of 1022 - a file that holds more than
                            # the product (content twice, a collection, another edition): review list
                            more_ = round((abs_dur - rt_) / 60)
                            logging.info(f"        ⚠️ The audio is {more_} min longer than Audible's edition ({round(rt_ / 60)} min): review list")
                            add_review(key, title, 'too_long', str(more_), f"the audio is {more_} min longer than Audible's edition of {round(rt_ / 60)} min - content twice, a collection or another edition?")
                        elif rt_ and abs_dur and abs_dur - rt_ > DUP_MIN_EXCESS and CHAPTER_AUDIO:
                            dup_, dup_read_ = repeated_audio(item_data, abs_dur - rt_)
                            if dup_:
                                # F638 (chain 2026-12-10, 'Bog Standard Isekai 1 - Scarred' +22.6 min: chapter 34 twice): the file's own
                                # pauses show the extra length is one stretch of audio twice - a damaged release; the chain fetches a clean one
                                more_ = round((abs_dur - rt_) / 60); ch_dup_ = True
                                why_d = (f"{dup_[1] / 60:.0f} min of audio from {format_time(dup_[0])} are in the file twice "
                                         f"({dup_[2]} pauses repeat {format_time(dup_[3])} later)")
                                logging.info(f"        ⚠️ The audio is {more_} min longer than Audible's edition: {why_d} - review list + redownload")
                                add_review(key, title, 'too_long', str(more_), f"the audio is {more_} min longer than Audible's edition of {round(rt_ / 60)} min: {why_d}")
                                redownload_flag(key, item_data, 'too_long', f"the file is {more_} min longer than Audible's edition: {why_d}")
                            else: dup_settled_ = dup_read_
                        elif rt_ and abs_dur and abs_dur - rt_ <= DUP_MIN_EXCESS: dup_settled_ = True
                        poor = chapters_poor(abs_chs, abs_dur)
                        ch_checked_ = True  # the chapter/length checks ran: an 'incomplete' entry they no longer raise is obsolete
                        if poor and 'lock_chapters' in tags: logging.info("        🔒 Chapters not replaced (locked)")
                        elif poor and abs_dur and abs_chs and max(float(c.get('end') or 0) for c in abs_chs) > abs_dur + 300 \
                                and aud_data.get('runtime_sec') and aud_data['runtime_sec'] > abs_dur + 300 \
                                and (core_rt_ := core_runtime(asin, aud_data)) > abs_dur + 300:  # user 2026-11-10: only > 5 min on the list; F321 without extras
                            # the chapters AND Audible's runtime say the book is longer than the file: the file probably lacks its end
                            # (incomplete download) - nothing is cut, the user is told (round 'chapters', 2026-11-10: 'The Long Way' -78 min)
                            miss_ = round((core_rt_ - abs_dur) / 60)
                            logging.info(f"        ⚠️ The file seems incomplete: chapters and Audible's runtime are {miss_} min longer than the file - review list")
                            add_review(key, title, 'incomplete', str(miss_), f"the audio file is {miss_} min shorter than its chapters and Audible's runtime - incomplete download or a shorter edition?")
                            redownload_flag(key, item_data, 'incomplete', f"the file is {miss_} min shorter than Audible's edition and its own chapters", missing_min=miss_)
                            ch_incomplete_ = True
                        elif poor and abs_dur and not (aud_ch := audible_chapters(asin, aud_data.get('domain'))) and poor in ('no chapters', 'a single chapter'):
                            logging.info("        ⚠️ The book has no chapters and Audible has none for it: review list")
                            add_review(key, title, 'chapters', poor, "the book has no chapters and Audible lists none for this product - add them in ABS (Edit > Chapters)")
                        elif poor and abs_dur and aud_ch:
                            new_chs, why_c = match_chapters(abs_chs, abs_dur, aud_ch)
                            aud_len_ = sum(x[1] for x in (aud_ch[0] or []))
                            if new_chs and poor == 'chapters end long before the file does' and aud_len_ and abs(aud_len_ - abs_dur) > max(300, 0.05 * abs_dur):
                                # chapter loop 2026-11-15: 'Sherlock Holmes: The Definitive Collection' 9233 min, Audible's chapters 4318 min -
                                # the file holds more than this product: its chapters would not cover it either
                                new_chs, why_c = None, f"Audible's chapters cover {aud_len_ / 60:.0f} of {abs_dur / 60:.0f} min"
                            if new_chs and not cover_verified and not ((an_ := anchor_align(abs_chs, aud_ch[0], abs_dur, 0.95)) and an_[2] >= 7) \
                                    and not (why_c.startswith(DRIFT_MARKS_WHY) and len(new_chs) >= 8):  # 13 marks on one line prove the recording too
                                new_chs, why_c = None, 'recording not verified and the chapter marks do not prove it'
                            if new_chs and poor == 'a single chapter' and len(new_chs) <= 1:
                                # audit 2026-11-28 ('Guns': its single chapter was rewritten in every run - Audible lists one chapter too)
                                new_chs, why_c = None, "Audible lists a single chapter too"
                            if new_chs and poor == 'only numbered chapters without names' and all(RE_GENERIC_CH.match(c['title'] or '') for c in new_chs) \
                                    and not __import__('chapter_audio').coarse_parts(abs_chs, len(new_chs), abs_dur) \
                                    and not (len(new_chs) > len(abs_chs) and all(min(abs(float(o_.get('start') or 0) - float(n_['start'])) for n_ in new_chs) <= 3
                                                                                 for o_ in abs_chs)):  # 1-h file parts: Audible's finer list
                                # (loop 2026-11-29, Tanya 2: 13 marks = 13 of Audible's 16 starts, numbering shifted: the finer list wins)
                                new_chs, why_c = None, "Audible's chapters have no names either"  # 'Chapter 1' for 'Chapter 1': nothing gained
                            if new_chs and (same_chapters(new_chs, abs_chs, tol=3.0) or (
                                    same_chapters(new_chs, abs_chs, tol=30.0) and str((journal_last(key, 'chapters') or {}).get('source') or '') == 'chapter_check')):
                                # (loop 2026-11-29: Excalibur again - the chapter check's list on the pauses is 3.3 s from Audible's intro-shifted
                                # one, both wrote in turn. The chapter check measured the file: its list of the SAME chapters stays)
                                # big run 2026-11-28 (Excalibur, Enemy of God, Four Past Midnight: Audible itself lists the 6 file parts): the same
                                # list was written again on every run - nothing to do. 3 s: the night chapter run 2026-11-29 put them on the file's
                                # pauses (up to 3 s from Audible's list) - the next run wrote Audible's list as listed again
                                new_chs, why_c = None, "Audible's chapters are the book's chapters already"
                            au0_ = None
                            if new_chs and (why_c.startswith('the file has no chapters, length within') or why_c.startswith("the file lacks Audible's")
                                            or why_c.startswith('length matches Audible')) \
                                    and 'lock_chapters' not in tags \
                                    and (au0_ := audio_chapters(iid, key, title, item_data, abs_chs, abs_dur, aud_ch, verified=cover_verified))[0]:
                                # 2026-11-26: Audible's list as it is can be up to a minute off; on the file's pauses it is exact.
                                # audit 2026-11-28 ('And Another Thing...': the length rule shifted Audible's list by the 5 s intro the file
                                # seemed to lack, the pauses put it at +8.5 s, 14/14 starts): an intro/outro shift asks the pauses first too
                                # ('Fairy Tale': 'length matches Audible (-3.2 s)' put chapters up to 10.6 s off, the pauses 34/35): that one too
                                stats['chapters'] += 1
                                ch_done_ = True
                            elif new_chs and au0_ and (au0_[1] == SAME_CH_WHY or (poor == 'only numbered chapters without names' and (str(au0_[1]).endswith('kept') or 'no names either' in str(au0_[1])))):  # F366/F367: 'keep' only for the names case
                                logging.info(f"        ℹ️ Chapters kept: {au0_[1]}")  # never Audible's raw list over its aligned one (F367: the real verdict)
                            elif new_chs and au0_ is not None and au0_[1] in ('the audio file cannot be read here', 'pause analysis failed') \
                                    and (why_c.startswith("the file lacks Audible's") or why_c.startswith('length matches Audible')):  # F363: only when the audio was NOT read
                                # F362 (parallel review round 16): a SHIFTED list (up to 8.5 s off, audit 2026-11-28) only on the file's pauses - the
                                # pause check could not run now (cache only by day): the night chapter check does it
                                logging.info(f"        ℹ️ Chapters not taken now: {why_c} - the pauses are checked in the night window")
                            elif new_chs and abs_set_chapters(iid, key, title, new_chs, abs_chs, 'audible_chapters'):
                                stats['chapters'] += 1
                                ch_done_ = True
                                logging.info(f"        📑 Chapters {'would be ' if DRY_RUN else ''}taken from Audible: {len(new_chs)} (before: {poor}; {why_c})")
                            elif not new_chs and 'lock_chapters' not in tags and (au_ := audio_chapters(iid, key, title, item_data, abs_chs, abs_dur, aud_ch, verified=cover_verified))[0]:
                                stats['chapters'] += 1
                                ch_done_ = True
                            elif not new_chs:
                                logging.info(f"        ℹ️ Audible's chapters not taken: {why_c}" + (f"; pauses: {au_[1]}" if 'lock_chapters' not in tags else ''))
                                if poor in ('no chapters', 'a single chapter') and __import__('chapter_audio').cache_only() and 'lock_chapters' not in tags and au_[1] == 'the audio file cannot be read here':
                                    logging.info("        🌙 no entry: the file's pauses are measured only at night (02:00-06:00) - the night run decides")  # F505 (round 53, like F409)
                                elif poor in ('no chapters', 'a single chapter') and why_c != 'Audible lists a single chapter too':  # user 2026-11-10: books WITHOUT chapters that cannot be matched go on the list
                                    add_review(key, title, 'chapters', poor, f"the book has no chapters and Audible's do not fit reliably ({why_c}) - add them in ABS (Edit > Chapters)")
                        elif not poor and new_book and CHAPTER_AUDIO and abs_dur and abs_chs and 'lock_chapters' not in tags \
                                and (aud_ch := audible_chapters(asin, aud_data.get('domain'))) and len(aud_ch[0] or []) >= 4 \
                                and not ((an_ := anchor_align(abs_chs, aud_ch[0], abs_dur)) and abs(len(abs_chs) - len(aud_ch[0])) <= max(1, len(aud_ch[0]) // 10)):
                            # user 2026-11-26: a NEW book gets the chapter check of the scan task (chapter_check.classify): named own marks that do
                            # not sit at Audible's chapter starts - the file's pauses decide (own marks on the pauses are kept, misplaced ones replaced)
                            a_ok_, a_why_ = audio_chapters(iid, key, title, item_data, abs_chs, abs_dur, aud_ch)
                            if a_ok_: stats['chapters'] += 1; ch_done_ = True
                            else: logging.info(f"        ℹ️ Own chapters kept ({len(abs_chs)}, Audible {len(aud_ch[0])}): {a_why_}")

                # Hardcover: ratings only. Audible's clean title first, the ABS title as second comparison.
                hc_targets = hc_target_titles(aud_data if not skip_meta else None, search_title, title, meta.get('subtitle'), meta.get('series'))
                hc_wrong = False  # a cached / linked Hardcover book turned out to be another book (its old rating line must go)
                hc_kin_ = False
                if 'hardcover' in src_due or not HARDCOVER_ENABLED:
                    hc_data, hc_status = get_hardcover_data(key, hc_targets, list(dict.fromkeys([*authors, *((aud_data or {}).get('authors_raw') or [])])),  # ABS and Audible authors (ABS sometimes lists the translator)
                                                             None if locals().get('aud_other_book_') else asin, meta.get('isbn'), ov.get('hardcover'),  # F357: an ASIN proven wrong this run
                                                            use_cache=not item.get('_manual_trigger'),
                                                            abs_series=hc_series(meta, aud_data), lang=lang, abs_title=search_title)
                    hc_kin_ = bool(HC_CTX.get('kin'))  # F72: the only Hardcover candidate was proven another book (Dragon's Kin for Dragonsblood)
                else:
                    hc_data, hc_status = None, 'fresh'
                    logging.info(f"      -> ⏭️ Hardcover not asked: {source_note(key, 'hardcover')}")
                if hc_data and hc_rejected(key, hc_data.get('url')) and not (aud_data and aud_data.get('title_raw') and not aud_data.get('related_edition') and not skip_meta):
                    # F357: your discard holds also when the cross-check below does not run (skip_meta / other edition / no Audible product)
                    logging.info(f"        ⏭️ Hardcover '{hc_data.get('title')}': you discarded this book on the review list - not used"); hc_data, hc_status = None, 'not_found'
                if hc_data and hc_data.get('id') and not DRY_RUN: HC_CACHE[key] = hc_cache_entry(key, hc_data)
                hc_cc_ran_ = bool(hc_data and aud_data and aud_data.get('title_raw') and not aud_data.get('related_edition') and not skip_meta)  # F440
                # F440 / F441: the book language for Hardcover's year / ISBN - ABS, this run's, the (other) Audible edition's (same language,
                # F262), else the first author's library language (F390: >= 2 books, 90 %) - only for these Hardcover checks, never written
                hc_bl_ = map_language(meta.get('language') or lang or ((aud_data or {}).get('meta_raw') or {}).get('language'))                     or (author_language(lib_id, authors) if authors else None)
                if hc_data and aud_data and aud_data.get('title_raw') and not aud_data.get('related_edition') and not skip_meta:  # every Hardcover hit is cross-checked against the Audible product
                    cc_ok, cc_why = hc_audible_crosscheck(hc_data, aud_data)
                    if not cc_ok and hc_data.get('source') == 'cache':  # the cached id came from earlier (wrong) data: forget it, search again
                        logging.info(f"        ♻️ Cached Hardcover '{hc_data.get('title')}' does not fit Audible '{aud_data.get('title_raw')}' ({cc_why}): cache dropped, searching again")
                        HC_CACHE.pop(key, None); hc_wrong = True
                        hc_data, hc_status = get_hardcover_data(key, hc_targets, list(dict.fromkeys([*authors, *((aud_data or {}).get('authors_raw') or [])])), asin, meta.get('isbn'),
                                                                ov.get('hardcover'), use_cache=False, abs_series=hc_series(meta, aud_data),
                                                                lang=lang, abs_title=search_title)
                        if hc_data and hc_data.get('id') and not DRY_RUN: HC_CACHE[key] = hc_cache_entry(key, hc_data)
                        cc_ok, cc_why = hc_audible_crosscheck(hc_data, aud_data) if hc_data else (True, '')
                    if hc_data and not cc_ok and hc_data.get('source') in ('ASIN', 'ISBN') and not ov.get('hardcover'):
                        # user 2026-11-24 (Gryphon Chronicles 2 and 3: Hardcover maps their ASINs to book 1 'The Lost Heir'): Hardcover's
                        # identifier link is wrong - the book is searched by title and author instead
                        logging.info(f"        ♻️ Hardcover links this {hc_data['source']} to '{hc_data.get('title')}', not Audible '{aud_data.get('title_raw')}' ({cc_why}): searching by title")
                        HC_CACHE.pop(key, None)
                        hc_data, hc_status = get_hardcover_data(key, hc_targets, list(dict.fromkeys([*authors, *((aud_data or {}).get('authors_raw') or [])])), None, None,
                                                                None, use_cache=False, abs_series=hc_series(meta, aud_data),
                                                                lang=lang, abs_title=search_title)
                        if hc_data and hc_data.get('id') and not DRY_RUN: HC_CACHE[key] = hc_cache_entry(key, hc_data)
                        cc_ok, cc_why = hc_audible_crosscheck(hc_data, aud_data) if hc_data else (True, '')
                    if hc_data and cc_ok and hc_rejected(key, hc_data.get('url')):
                        cc_ok, cc_why = False, 'you discarded this Hardcover book on the review list'  # F276 (parallel review round 5): the decision was ignored
                    if hc_data and cc_ok: hc_data['_cc_ok'] = True  # F357: passed the Audible cross-check
                    if hc_data and not cc_ok:
                        # F630: '[^\s,]' - '\S+' took 'author ✓,' when more followed (', other number of the same series'), so another
                        # volume of the series (Death: Genesis 12 -> #7, Five Ways -> Four Ways to Forgiveness) landed on the review list
                        m_cc = re.search(r'title ([\d.]+), author ([^\s,]+)', cc_why)
                        other_ = bool(m_cc and float(m_cc.group(1)) < 0.5 and m_cc.group(2) == '✓') \
                            or bool(m_cc and m_cc.group(2) == '✓' and 'other number of the same series' in cc_why)
                        # (import check 2026-11-29 'The Remaining: Aftermath': the search landed on #1 'Allegiance' of the same author and
                        # series - another book for certain, no question for the review list)
                        # user 2026-11-24: a hit with a clearly different title by the same author is ANOTHER book of the author ('The Lost Heir'
                        # for book 2, 'The Blood Mirror' for 'Düsterer Ruhm' - you rejected it): no question, simply no Hardcover rating
                        logging.info(f"        ⚠️ Hardcover '{hc_data.get('title')}' does not look like Audible '{aud_data.get('title_raw')}' ({cc_why}): Hardcover ratings are NOT used"
                                     f"{' (another book of the author)' if other_ else ' (review list)'}")
                        if not other_ and not ('other volume' in cc_why or 'discarded' in cc_why):  # F290
                            add_review(key, title, 'hardcover', hc_data.get('url'), f"Hardcover book differs from the Audible product ({cc_why})")
                        if HC_CACHE.get(key, {}).get('id') == hc_data.get('id'): HC_CACHE.pop(key, None)
                        hc_data = None; LOOKUP_HITS['hardcover'] = None; hc_wrong = True; hc_status = 'not_found'  # F277
                    elif hc_data:
                        logging.info(f"        ✓ Hardcover cross-check against Audible: {cc_why}")
                        hc_learn_roles(hc_data)
                        # user 2026-11-15: publishedYear = the book's first release (Hardcover, cross-checked against Audible), not the audiobook's;
                        # never later than Audible's release of this recording
                        hy_ = hc_data.get('year'); ay_ = parse_release_year(((aud_data or {}).get('meta_raw') or {}).get('releaseDate'))
                        if lib_ok_ and (hy_e_ := hc_editions_first_year(hy_, hc_data.get('edition_years'))):
                            logging.info(f"        ℹ️ Hardcover's first release {hy_} does not fit its editions: {hy_e_} taken ({sum(1 for y in hc_data.get('edition_years') or [] if y == hy_e_)} editions)")
                            hy_ = hy_e_
                        elif lib_ok_ and not is_light_novel(meta.get('genres'), hc_data, titles=(title, (aud_data or {}).get('title_raw')), publisher=meta.get('publisher')) and (hy_m_ := hc_majority_year(hy_, hc_data.get('edition_years'), ay_)):  # F491 (round 45): LN evidence too (F457)
                            # (F131: not for a light novel - its many English editions are the translation, the few Japanese ones the original)
                            logging.info(f"        ℹ️ Hardcover's first release {hy_} rests on {sum(1 for y in hc_data.get('edition_years') or [] if abs(y - int(hy_)) <= 1)} edition(s), "
                                         f"{sum(1 for y in hc_data.get('edition_years') or [] if hy_m_ - 1 <= y <= hy_m_ + 1)} say {hy_m_}: {hy_m_} taken")
                            hy_ = hy_m_
                        # check after the first real run 2026-11-15: a title search can land on another book that lists this title as an
                        # alternative ('Dragonsblood' -> Dragon's Kin 2003, 'Bog Standard Isekai: Scarred' -> 'Scarred' 2007): the year is only
                        # taken from an ASIN / ISBN match or a close title (translations keep their year)
                        hy_ok = hc_year_title_ok(hc_data, title, (aud_data or {}).get('title_raw'), cc_why)  # F448: + edition title / alternative title with author
                        # F623 (year loop round 1, 2026-12-08: Artemis Fowl, How to Break a Dragon's Heart, Monolith): the title this run just
                        # cleaned ('Heaven's Laws: Monolith' -> 'Monolith') counts too - 'title' is still the one the run started with
                        if not hy_ok and str(meta.get('title') or '').strip() and meta.get('title') != title:
                            hy_ok = hc_year_title_ok(hc_data, meta.get('title'), (aud_data or {}).get('title_raw'), cc_why)
                        # F457: a light novel by its genres OR its evidence (title, publisher, Hardcover's votes - F426): the original year counts
                        ln457_ = is_light_novel(meta.get('genres'), hc_data, titles=(title, (aud_data or {}).get('title_raw')), publisher=meta.get('publisher'))
                        # F131: a light novel's year never moves LATER - Hardcover often lists only the English translation ('Reign of the Seven
                        # Spellblades' 2: 2019 in ABS, Hardcover's only edition the English one of 2021); the original is earlier
                        if hy_ and hy_ok and str(hy_).isdigit() and 1400 < int(hy_) <= datetime.now().year and (not ay_ or int(hy_) <= int(ay_)) \
                                and hc_year_plausible(hy_, hc_data.get('edition_years'), ln457_) \
                                and not (ln457_ and str(meta.get('publishedYear') or '').strip().isdigit()
                                         and int(hy_) > int(str(meta.get('publishedYear')).strip())) \
                                and str(hy_) != str(meta.get('publishedYear') or '').strip() and 'lock_year' not in tags and not skip_meta \
                                and hc_year_language_ok(hc_data, hy_, map_language(meta.get('language') or lang), is_light_novel(meta.get('genres'))) \
                                and abs_update(iid, key, title, {'publishedYear': str(hy_)}, meta, 'book_year'):
                            logging.info(f"        📅 Year: '{meta.get('publishedYear')}' -> '{hy_}' (first release of the book, Hardcover){' (DRY_RUN, not saved)' if DRY_RUN else ''}")
                        elif lib_ok_ and hy_ and hy_ok and str(hy_) == str(meta.get('publishedYear') or '').strip() and 'lock_year' not in tags and not skip_meta \
                                and not hc_year_plausible(hy_, hc_data.get('edition_years')) and not is_light_novel(meta.get('genres')) \
                                and (fy_ := hc_plausible_year(hy_, hc_data.get('edition_years'), ay_)) \
                                and abs_update(iid, key, title, {'publishedYear': str(fy_)}, meta, 'book_year'):
                            # loop 2026-11-29 (The Traitor 1998, every edition 2023; Skull Road 1990 / BuyMort: Closing Time 2016 from ONE stray
                            # edition): the year in ABS is Hardcover's implausible one, taken before the edition check - repaired
                            logging.info(f"        📅 Year: '{hy_}' -> '{fy_}' (Hardcover's {hy_} fits none of its editions){' (DRY_RUN, not saved)' if DRY_RUN else ''}")
                        elif lib_ok_ and hy_ and hy_ok and ay_ and str(meta.get('publishedYear') or '').strip() == str(ay_) and 'lock_year' not in tags and not skip_meta \
                                and str(hy_).isdigit() and not hc_year_plausible(hy_, hc_data.get('edition_years')) \
                                and (fy_ := hc_plausible_year(hy_ if int(hy_) > 1400 else 1, hc_data.get('edition_years'), ay_)) and str(fy_) != str(ay_) \
                                and abs_update(iid, key, title, {'publishedYear': str(fy_)}, meta, 'book_year'):
                            # loop 2026-11-30 (F77): the year in ABS is only Audible's release of this recording (Lockwood 1: 2026, The Robots of
                            # Dawn: 2024) because Hardcover's own year was implausible (8, 1958) - its editions' clear majority is the book's year
                            logging.info(f"        📅 Year: '{meta.get('publishedYear')}' -> '{fy_}' (the audiobook's release; Hardcover's {hy_} fits none of its editions, {fy_} does){' (DRY_RUN, not saved)' if DRY_RUN else ''}")
                        elif lib_ok_ and hy_ and str(hy_).isdigit() and 'lock_year' not in tags and not skip_meta \
                                and (why623_ := hc_year_relaxed(hy_, meta.get('publishedYear'), ay_, hy_ok, hc_year_plausible(hy_, hc_data.get('edition_years'), ln457_),
                                                                cc_why, hc_data.get('edition_years'), series_neighbour_years(lib_id, key, meta.get('series')),
                                                                hc_data.get('title'), title)) \
                                and hc_year_language_ok(hc_data, hy_, map_language(meta.get('language') or lang), is_light_novel(meta.get('genres'))) \
                                and (old623_ := str(meta.get('publishedYear') or '').strip()) \
                                and abs_update(iid, key, title, {'publishedYear': str(hy_)}, meta, 'book_year'):
                            # F623 (year loop round 1, 2026-12-08): the year was this recording's Audible release and Hardcover's earlier one failed
                            # only ONE check (Die Furcht des Weisen 1 2012 -> 2011, Artemis Fowl 2004 -> 2001, Secrets of the Deep 2024 -> 2016)
                            logging.info(f"        📅 Year: '{old623_}' -> '{hy_}' (first release of the book, Hardcover; {why623_}){' (DRY_RUN, not saved)' if DRY_RUN else ''}")
                        elif (why456_ := hc_year_skip_reason(hy_, hy_ok, ay_, hc_data.get('edition_years'), meta.get('publishedYear'), ln457_, is_light_novel(meta.get('genres')),
                                                             'lock_year' in tags, skip_meta)):
                            # F456 (shadow test 2026-12-03 P5: Tanya the Evil 3-6, Of Shadow and Sea, Providence kept Audible's year without a word)
                            logging.info(f"        ⏭️ Hardcover's year {hy_} not taken: {why456_}")
                if hc_data and hc_sure_match(hc_data, title, authors):
                    if not hc_cc_ran_ and not str(meta.get('publishedYear') or '').strip() and 'lock_year' not in tags and hc_bl_ in ('English', 'German') \
                            and (hy0_ := hc_fill_year(hc_data, parse_release_year(((aud_data or {}).get('meta_raw') or {}).get('releaseDate')), lib_ok_,
                                                      is_light_novel(meta.get('genres'), hc_data, titles=(title, (aud_data or {}).get('title_raw')), publisher=meta.get('publisher')), hc_bl_)) \
                            and abs_update(iid, key, title, {'publishedYear': str(hy0_)}, meta, 'book_year'):
                        # F440 (shadow test 2026-12-03): no ASIN / only another edition - the year came only from the cross-check path
                        logging.info(f"        📅 Year: '' -> '{hy0_}' (first release of the book, Hardcover; no Audible cross-check){' (DRY_RUN, not saved)' if DRY_RUN else ''}")
                        meta['publishedYear'] = str(hy0_)  # F439 (round 36): the Classics check below (F421) sees the year just written
                    # user 2026-11-16: Hardcover fills EMPTY series / genres when Audible has none (books not on Audible, e.g. 'Malice')
                    hc_aud_ser = bool(aud_data and (aud_data.get('series') or (aud_data.get('meta_raw') or {}).get('series')))
                    upd_ = {}
                    hs_name, hs_pos = ((hc_data.get('series') or [('', None)])[0])
                    if not meta.get('series') and not hc_aud_ser and hs_name and hs_pos is not None and 'lock_series' not in tags \
                            and not hc_series_foreign(hs_name, hc_data, title, (aud_data or {}).get('title_raw'), meta.get('language') or lang) \
                            and normalize_title_text(title) not in {normalize_title_text(p_) for p_ in [hs_name] + re.split(r'\s+[/&]\s+', hs_name)[:1]}:  # 'The Tatami Galaxy' #1 on The Tatami Galaxy: noise; F315 'Cujo / Rattlesnakes' too; F453
                        q_ = str(hs_pos).rstrip('0').rstrip('.') if '.' in str(hs_pos) else str(hs_pos)
                        if re.fullmatch(r'\d+(\.\d+)?', q_): upd_['series'] = [{'name': hs_name, 'sequence': q_}]
                    elif not meta.get('series') and not hc_aud_ser and hs_name and hs_pos is not None and 'lock_series' not in tags \
                            and hc_series_foreign(hs_name, hc_data, title, (aud_data or {}).get('title_raw'), meta.get('language') or lang):
                        logging.info(f"        ⏭️ Hardcover's series '{hs_name}' not taken: Hardcover's own title / another language's work")  # F453
                    # user 2026-11-16: fewer than GENRE_MAX genres / 6 tags after Audible -> filled up with Hardcover's (voted genres only:
                    # >= 2 votes and >= 20 % of the top genre's; single votes are often junk like '["Fantasy"' or 'Calibre Import')
                    g_now = [g for g in (meta.get('genres') or []) if isinstance(g, str)]  # F201: what ABS has now (meta follows the written values)
                    if g_empty_ and 'lock_genres' not in tags and (fx464_ := hc_main_genre_fix(g_now, hc_data.get('genre_votes'), user_dropped(key, 'genres'))):
                        # F464 (shadow test 2026-12-03 P6): Audible's only genre of a new book is an odd category of its listing (Steelheart
                        # 'Romance' from the Gollancz listing, Outcast of Redwall 'Contemporary Fiction') while Hardcover's readers vote Fantasy /
                        # Science Fiction and not it - Hardcover's main genre instead
                        logging.info(f"        🔁 Genres: {g_now} -> {fx464_} (Audible's only genre contradicts Hardcover's readers)")
                        # F476 (pre-deploy review 2026-12-03): the odd genre's ladder stays in GENRE_LADDERS - both rebuilds (book step, series
                        # task) added it back (Outcast of Redwall 'Contemporary Fiction', Steelheart 'Romance'): remembered as a series drop
                        from abs_series import HCFIX_PREFIX as _hfx, genre_key as _gk476
                        gone464_ = {_gk476(x) for x in g_now} - {_gk476(x) for x in fx464_ if isinstance(x, str)}
                        upd_['genres'] = fx464_; g_now = list(fx464_)
                        if gone464_:
                            with IO_LOCK:
                                GENRE_SERIES_DROPS[key] = sorted(set(GENRE_SERIES_DROPS.get(key) or ()) | gone464_)
                                GENRE_SERIES_DROPS[_hfx + key] = sorted(set(GENRE_SERIES_DROPS.get(_hfx + key) or ()) | gone464_)
                                if not DRY_RUN: rw_json(GENRE_SERIES_DROPS_FILE, GENRE_SERIES_DROPS)  # review: saved at once (single-book runs skip the series task's save)
                    add_ = hc_fill_genres(g_now, hc_data.get('genre_votes'), GENRE_MAX or 6, map_language(meta.get('language') or lang), known_genre_keys(),
                                          GENRE_LADDERS.get(key)) if 'lock_genres' not in tags else []  # F626: the ladders judge audience genres
                    from abs_series import genre_key as _gk2
                    add_ = [g for g in add_ if _gk2(g) not in user_dropped(key, 'genres')]  # F128
                    if add_:
                        upd_['genres'] = g_now + add_
                        with IO_LOCK: AUD_GENRES.update(add_)  # like Audible's: never removed as 'only this book has it' (no ping-pong)
                    # F421 (user 2026-12-03): LitRPG / Light Novel from Hardcover's votes of this run - with Audible's ladders through the book step's
                    # rebuild (it drops the LitRPG stand-ins and keeps the hint genre on a full list), else added
                    from abs_series import genre_hints as _gh2, hint_votes as _hv2, rebuild_genres as _rg2, modern_book as _mb2
                    hv2_ = _hv2(hc_data.get('genre_votes'))
                    base2_ = upd_.get('genres') or g_now
                    lads2_ = GENRE_LADDERS.get(key)
                    hint2_ = [g_ for g_ in _gh2(hc=hv2_, ladders=lads2_, cur=base2_) if _gk2(g_) not in {_gk2(x) for x in base2_} | user_dropped(key, 'genres')] \
                        if hv2_ and 'lock_genres' not in tags else []
                    if hint2_:
                        drop2_ = set(GENRE_SERIES_DROPS.get(key) or ()) | ({'classics'} if _mb2(meta.get('publishedYear')) else set()) | user_dropped(key, 'genres')
                        new2_ = _rg2(hint2_ + base2_, lads2_, GENRE_MAX or 6, drop2_, dict(GENRE_HC.get(key) or (HC_CACHE.get(key) or {}).get('gv') or {}, **hv2_)) \
                            if lads2_ else (hint2_ + base2_)[:max(GENRE_MAX or 6, len(base2_))]
                        if new2_ and {_gk2(x) for x in hint2_} <= {_gk2(x) for x in new2_} and sorted(map(_gk2, new2_)) != sorted(map(_gk2, g_now)):
                            upd_['genres'] = new2_
                            with IO_LOCK: AUD_GENRES.update(hint2_)
                    t_now = [t for t in ((item_data.get('media') or {}).get('tags') or []) if isinstance(t, str)]
                    # F186 (parallel review 2026-12-02): only the theme tags really written - a dropped (undone) one came back as 'present'
                    t_now += [t for t in (locals().get('th_ok_') or []) if t not in t_now]  # theme tags just added from Audible's categories
                    th2_ = hc_fill_theme_tags(t_now, hc_data.get('genre_votes')) if not ({'lock_tags', 'lock_all'} & set(tags)) else []
                    th2_ = [t for t in th2_ if t.lower() not in user_dropped(key, 'tags')]  # F128
                    if th2_ and abs_update(iid, key, title, {}, meta, 'theme_tags', tags=t_now + th2_, old_tags=t_now):
                        logging.info(f"        🔖 Tags: +{th2_} (themes from Hardcover's genres){' (DRY_RUN, not saved)' if DRY_RUN else ''}")
                    if upd_ and abs_update(iid, key, title, upd_, meta, 'hardcover_meta'):
                        logging.info(f"        📚 From Hardcover: {upd_}{' (DRY_RUN, not saved)' if DRY_RUN else ''}")
                    if nb_sub_ and not str(meta.get('subtitle') or '').strip() and not ({'lock_subtitle', 'lock_title'} & set(tags)) and not file_tag_subtitle(item_data) \
                            and (hs_ := hc_title_tail(hc_data.get('title'), meta.get('title') or title, meta.get('series') or [], meta.get('language') or lang)) \
                            and abs_update(iid, key, title, {'subtitle': hs_}, meta, 'hardcover_subtitle'):
                        # F416 (shadow test 2026-12-03): a new book (folder data only) whose subtitle is still empty after every rule - the
                        # subtitle of its verified Hardcover title ('Babel' + 'Or the Necessity of Violence: ...'); labels / marketing never
                        logging.info(f"        📚 Subtitle from Hardcover: '{hs_}'{' (DRY_RUN, not saved)' if DRY_RUN else ''}")
                        meta['subtitle'] = hs_
                if hc_data and hc_data.get('genre_votes') is not None:
                    from abs_series import canonical_genre as _cg3
                    gv_ = {'Fantasy': 0, 'Science Fiction': 0}
                    for t_, c_ in hc_data.get('genre_votes') or []:
                        if _cg3(t_ or '') in gv_: gv_[_cg3(t_)] = max(gv_[_cg3(t_)], int(c_ or 0))
                    from abs_series import hint_votes as _hv3
                    gv_.update({g_: n_ for g_, n_ in _hv3(hc_data.get('genre_votes')).items() if n_})  # F421: LitRPG / Light Novel votes for later runs
                    with IO_LOCK:
                        GENRE_HC[key] = gv_
                        if key in HC_CACHE and not DRY_RUN: HC_CACHE[key]['gv'] = gv_  # for the genre step of the next run (it runs before Hardcover)
                if HARDCOVER_ENABLED and hc_status != 'fresh': stats['hc_found' if hc_data else 'hc_missing'] += 1
                sst_record(key, 'hardcover', 'found' if hc_data else hc_status, LOOKUP_HITS['hardcover'])
                if co_late and 'lock_authors' not in tags:
                    # user 2026-11-24: Audible's co-authors of this recording are added - unless this book's Hardcover entry (cross-checked
                    # above) credits them with another role ('Illustrator', 'Translator', 'Editor', ...)
                    hc_role_ = {author_key_s(((c or {}).get('author') or {}).get('name') or ''): (c or {}).get('contribution')
                                for c in ((hc_data or {}).get('contributions') or []) if (c or {}).get('contribution') not in (None, '', 'Author')}
                    hc_auth_ = {author_key_s(((c or {}).get('author') or {}).get('name') or '') for c in ((hc_data or {}).get('contributions') or [])
                                if (c or {}).get('contribution') == 'Author'} - {''}  # only an explicit role (old answers without roles prove nothing)
                    add_ = [an for an in co_late[1] if not is_role_name(an) and author_key_s(an) not in hc_role_
                            and name_key(an) not in {name_key(x) for x in user_dropped(key, 'authors')}]  # F379: an author YOU removed never comes back
                    add_ += [an for an in co_late[2] if author_key_s(an) in hc_auth_ and author_key_s(an) not in hc_role_
                             and name_key(an) not in {name_key(x) for x in user_dropped(key, 'authors')}]  # F74 / F379
                    # (F371 taken back, round 23: it refused real co-authors on their first shared volume - Janci Patterson, Sarah A. Hoyt -
                    # to catch one illustrator; illustrators are left to role credits / the review list)
                    for an in co_late[2]:
                        if an in add_: logging.info(f"        ℹ️ {an}: a role name elsewhere, but this book's Hardcover entry credits them as author")
                    for an in co_late[1]:
                        if an not in add_: logging.info(f"        ℹ️ Not added as author: {an} ({hc_role_.get(author_key_s(an)) or 'translator / illustrator / editor'})")
                    base_ = [x.get('name') if isinstance(x, dict) else x for x in (meta.get('authors') or [])] or list(authors)  # F273: what ABS has (meta follows the written values, F201)
                    if add_:
                        order_ = [b_ for b_ in co_late[0] if b_ in add_ or match_author(base_, b_)]
                        lead_ = editor_lead(base_, order_, (aud_data or {}).get('authors_raw')) if lib_ok_ else []
                        new_a = lead_ + [next((a_ for a_ in base_ if match_author([a_], b_)), b_) for b_ in order_] \
                            + [a_ for a_ in base_ if a_ not in lead_ and not any(match_author([a_], b_) for b_ in order_)]
                        new_a = list(dict.fromkeys(new_a))
                        if new_a != base_ and abs_update(iid, key, title, {'authors': [{'name': n_} for n_ in new_a]}, {'authors': [{'name': n_} for n_ in base_]}, 'audible_meta'):
                            auth_wr_ = True
                            logging.info(f"        👥 Authors: {base_} -> {new_a} (co-author on Audible for this recording){' (DRY_RUN, not saved)' if DRY_RUN else ''}")
                if lib_ok_ and not auth_wr_ and aud_data and aud_data.get('meta_raw') and not skip_meta and not aud_data.get('related_edition') \
                        and 'authors' not in abs_updates and 'lock_authors' not in tags \
                        and (ord_ := main_author_first(list(authors), aud_data.get('authors_raw'))) \
                        and abs_author_order(iid, key, title, list(authors), ord_, 'author_order'):
                    logging.info(f"        👥 Author order: {list(authors)} -> {ord_} (Audible's first author first){' (DRY_RUN, not saved)' if DRY_RUN else ''}")
                if hc_data and (not aud_data or aud_data.get('related_edition')) and 'lock_asin' not in tags:
                    via = hc_audio_asin(hc_data, abs_dur, authors, hc_targets, meta.get('narrators') or [], lang)
                    if via and via[0] != asin:
                        logging.info(f"        ✨ NEW ASIN via Hardcover edition: {via[0]} (evidence: {', '.join(via[1])})")
                        ok_hc_ = abs_update(iid, key, title, {'asin': via[0]}, {'asin': asin}, 'hardcover_asin')  # F184: only a written ASIN counts
                        if ok_hc_:
                            logging.info(f"        💾 ASIN {'would be updated (DRY_RUN)' if DRY_RUN else 'updated in ABS'}.")
                            with IO_LOCK: ASIN_OWNERS.setdefault(via[0], set()).add(key)
                            asin, aud_data = via[0], via[2]
                            stats['asin_found'] += 1; stats['asin_migrated'] += 1
                        else: logging.info(f"        ⏭️ ASIN {via[0]} not written - nothing is taken from that product in this run")
                        if ok_hc_ and not DRY_RUN and not item.get('_second_pass'):
                            # new-books test 2026-11-16: the metadata sync ran before Hardcover - the book is processed once more at the end
                            # of the book step with its new ASIN (title, series, narrators, cover in ONE run)
                            with IO_LOCK: SECOND_PASS.append(item)

                isbn_written = False
                bad_isbn = isbn_bad_reason(meta.get('isbn'))
                if not bad_isbn and (i_c := normalize_isbn(meta.get('isbn'))):
                    # round 5 (2026-11-09): a German edition's ISBN on an English book (Dungeon Crawler Carl 978-3-7480...), a French one on a
                    # German book, or the same ISBN on several different books (Ishura 2 = Overlord 9): replaced only by a verified ISBN below
                    l_c = map_language(meta.get('language')) if meta.get('language') else None
                    foreign_ = ('9782', '9783', '9784', '97884', '97888', '97890', '97894')
                    # F271 (parallel review round 4): an English book takes only English groups (978-0/1, 979-8) - 979-10 (France), 978-602
                    # (Indonesia) passed the short block list; a German book also loses 979-1x / 978-6xx (978-1 stays: Pottermore editions)
                    if len(i_c) == 13 and ((l_c == 'English' and not i_c.startswith(ISBN_GROUPS['english'])) or
                                           (l_c == 'German' and i_c.startswith(tuple(x for x in foreign_ if x != '9783') + ('9791', '9786')))):
                        bad_isbn = f"registration group {i_c[:4]} does not fit a {l_c} book"
                    elif (others_ := [o for o in ISBN_OWNERS.get(i_c, set()) - {key} if KEY_ASIN.get(o) and KEY_ASIN.get(o) != asin]):
                        own_fits = lambda l: bool(l) and str(i_c).startswith(ISBN_GROUPS.get(str(l).lower(), ('-',)))
                        if not (own_fits(l_c) and any(not own_fits(KEY_LANG.get(o)) for o in others_)):  # Eragon (English, 978-0) keeps it, the German edition loses it
                            bad_isbn = 'the same ISBN is on another book of the library'
                empty_isbn = not str(meta.get('isbn') or '').strip()
                # ISBN = the PRINT edition (user decision 2026-11-04: the audiobook is identified by the ASIN). Wrong ISBNs are replaced and
                # empty ones filled, both only with the ISBN-13 of a print edition of the verified book (Hardcover), same language.
                if bad_isbn or (empty_isbn and hc_data and hc_data.get('id')):
                    verified = bool(hc_data and hc_data.get('id') and hc_data.get('source') in ('ASIN', 'search', 'cache', 'manual link') and asin and aud_data and not skip_meta)
                    isbn_lang_ = map_language(meta.get('language')) if meta.get('language') else (hc_bl_ or 'English')
                    if not verified and hc_isbn_sure(hc_data, title, authors, hc_bl_):
                        # F441 (shadow test 2026-12-03, 68 books): the PRINT ISBN belongs to the book, not to the recording - a sure Hardcover
                        # match in a known language is enough, no ASIN needed (an ISBN-tied hit is not: the ISBN came from ABS)
                        verified, isbn_lang_ = True, hc_bl_
                    fix, isbn_confirmed_ = None, False
                    old_isbn_ = normalize_isbn(meta.get('isbn')) or ''  # F389: before abs_update changes meta
                    if 'lock_isbn' in tags:
                        if bad_isbn: logging.info(f"        🔒 ISBN '{meta.get('isbn')}' looks wrong ({bad_isbn}) but is locked")
                    elif verified:
                        try: fix = hc_replacement_isbn(hc_data, asin, abs_dur, isbn_lang_)
                        except SourceBlockedException: fix = None
                        if fix and fix[0] == old_isbn_:
                            # F389 (round 29): Hardcover names exactly this ISBN as the verified book's print edition - it is THIS book's
                            # (Overlord 9 vs Ishura 2 holding the same ISBN); nothing to write, and no audio-ISBN fallback over it
                            logging.info(f"        ✓ ISBN {fix[0]} confirmed by Hardcover (print edition of this book): kept")
                            fix, isbn_confirmed_ = None, True
                        elif fix and (ISBN_OWNERS.get(fix[0], set()) - {key}):
                            logging.info(f"        ⛔ ISBN {fix[0]} already belongs to another book: not assigned")
                            fix = None
                        if fix and abs_update(iid, key, title, {'isbn': fix[0]}, meta, 'isbn_fix' if bad_isbn else 'isbn_fill_print'):
                            ISBN_OWNERS.setdefault(fix[0], set()).add(key); ISBN_OWNERS.get(old_isbn_, set()).discard(key)  # F389: owners stay current
                            if bad_isbn:
                                logging.info(f"        🔧 ISBN '{meta.get('isbn')}' is wrong ({bad_isbn}): replaced by {fix[0]} ({fix[1]}, Hardcover){' (DRY_RUN, not saved)' if DRY_RUN else ''}")
                                stats['isbn_repaired'] += 1
                            else:
                                logging.info(f"        🔧 ISBN added: {fix[0]} ({fix[1]}, Hardcover){' (DRY_RUN, not saved)' if DRY_RUN else ''}")
                                stats['isbn_added'] += 1
                    if not fix and bad_isbn and 'lock_isbn' not in tags and not skip_meta and not isbn_confirmed_:  # last fallback: the audio edition ISBN from Audible
                        a_i = audio_isbn_fallback(asin, aud_data, abs_dur, meta.get('narrators'), asin_from_search, key, meta.get('isbn'))
                        if a_i and abs_update(iid, key, title, {'isbn': a_i}, meta, 'isbn_fix_audible'):
                            fix = (a_i, 'audio edition ISBN, Audible'); ISBN_OWNERS.setdefault(a_i, set()).add(key); stats['isbn_repaired'] += 1
                            ISBN_OWNERS.get(old_isbn_, set()).discard(key)  # F389
                            logging.info(f"        🔧 ISBN '{meta.get('isbn')}' is wrong ({bad_isbn}): replaced by {a_i} (no print ISBN found; audio edition, Audible){' (DRY_RUN, not saved)' if DRY_RUN else ''}")
                    isbn_written = bool(fix)
                    if not fix and bad_isbn == 'value is an ASIN, not an ISBN' and asin and 'lock_isbn' not in tags and not skip_meta \
                            and abs_update(iid, key, title, {'isbn': ''}, meta, 'isbn_was_asin'):
                        # user 2026-11-15: an ASIN in the ISBN field goes (the book has its own ASIN; 135 books, mostly Kindle ASINs)
                        logging.info(f"        🧹 ISBN '{meta.get('isbn')}' is an ASIN, not an ISBN: removed{' (DRY_RUN, not saved)' if DRY_RUN else ''}")
                        fix = ('', 'removed'); isbn_written = True
                    if not fix and bad_isbn and 'lock_isbn' not in tags and not isbn_confirmed_:  # F389: a confirmed ISBN is no report entry
                        # nothing to decide (no candidate): not on the review list but in the report missing_isbn.json (status page)
                        logging.info(f"        ℹ️ ISBN '{meta.get('isbn')}' looks wrong ({bad_isbn}); no verified replacement, left unchanged (ISBN report)")
                        reports['isbn'][key] = {'key': key, 'title': title, 'author': ', '.join(authors or []), 'isbn': meta.get('isbn'), 'reason': bad_isbn,
                                                'hardcover_asked': bool(HARDCOVER_ENABLED and not HC_STATE.get('disabled')), 'ts': datetime.now().strftime('%Y-%m-%d')}
                if not bad_isbn or isbn_written or (bad_isbn and isbn_confirmed_): reports['isbn'].pop(key, None)
                gr_title = (aud_data or {}).get('title_raw') or search_title  # Audible's clean title searches best
                cached_url = ov.get('goodreads') or (None if item.get('_manual_trigger') else GR_CACHE.get(key))
                hc_gids = (hc_data or {}).get('gr_ids') or (hc_fetch_gr_ids(hc_data['id']) if hc_data and hc_data.get('id') and GOODREADS_ENABLED and not GR_STATE['blocked'] and 'goodreads' in src_due else [])
                GR_CTX['series'] = gr_book_series(meta, aud_data); GR_CTX['manual'] = ov.get('goodreads')  # F356 / F358: ov (test values in a dry run)
                if 'goodreads' in src_due or not GOODREADS_ENABLED:
                    gr_data, gr_status = get_goodreads_data(meta.get('isbn'), gr_title, authors, authors[0] if authors else "", cached_url, hc_gids,
                                                            force=bool(item.get('_manual_trigger') or ONLY_ITEMS))
                else:
                    gr_data, gr_status = None, 'fresh'
                    logging.info(f"      -> ⏭️ Goodreads not asked: {source_note(key, 'goodreads')}")
                sst_record(key, 'goodreads', gr_status, LOOKUP_HITS['goodreads'])
                if gr_data and gr_data.get('url') and not DRY_RUN: GR_CACHE[key] = gr_data['url']
                gr_gone_ = not gr_data and gr_status == 'not_found' and not (OVERRIDES.get(key) or {}).get('goodreads') and LOOKUP_HITS['goodreads'] is not None and (
                    (bool(GR_CACHE.get(key)) and bool(GR_CTX.get('cache_rejected'))) or (not GR_CACHE.get(key) and int(((SOURCE_STATE.get(key) or {}).get('goodreads') or {}).get('misses', 0) or 0) >= 2))  # F291/F304
                if gr_gone_ and not DRY_RUN:  # F274: the cached page no longer verifies (another volume): link + old line go
                    with IO_LOCK: GR_CACHE.pop(key, None)
                
                if gr_data and not meta.get('isbn') and not isbn_written:
                    # Only fill an empty ISBN, and only with a real ISBN (never an ASIN). Goodreads has the print
                    # edition's ISBN, so an existing ISBN is never overwritten.
                    new_id = normalize_isbn(gr_data.get('isbn'))
                    # code loop 2026-12-01 (F146): the Goodreads ISBN skipped the checks of the Hardcover path - a wrong check digit, or an ISBN
                    # another library book owns (an ISBN is never given to a second book)
                    if new_id and len(new_id) == 13 and not isbn_group_fits(new_id, map_language(meta.get('language') or lang)):
                        logging.info(f"        ⛔ Goodreads ISBN {new_id} not taken (registration group does not fit the book language)"); new_id = None  # F272
                    if new_id and (not isbn_checksum_ok(new_id) or (ISBN_OWNERS.get(new_id, set()) - {key})):
                        logging.info(f"        ⛔ Goodreads ISBN {new_id} not taken ({'check digit wrong' if not isbn_checksum_ok(new_id) else 'it belongs to another book'})")
                        new_id = None
                    if new_id and 'lock_isbn' in tags: logging.info("        🔒 ISBN Update Skipped (Locked)")
                    elif new_id and abs_update(iid, key, title, {'isbn': new_id}, meta, 'goodreads_isbn'):
                        ISBN_OWNERS.setdefault(new_id, set()).add(key)
                        logging.info(f"        🔧 ISBN added{' (DRY_RUN, not saved)' if DRY_RUN else ''}: {new_id}")
                        stats['isbn_added'] += 1
                        isbn_written = True
                if empty_isbn and not isbn_written and 'lock_isbn' not in tags and not skip_meta:  # no print ISBN anywhere: audio edition ISBN as the last fallback
                    a_i = audio_isbn_fallback(asin, aud_data, abs_dur, meta.get('narrators'), asin_from_search, key, None)
                    if a_i and abs_update(iid, key, title, {'isbn': a_i}, meta, 'isbn_fill_audible'):
                        ISBN_OWNERS.setdefault(a_i, set()).add(key); stats['isbn_added'] += 1; isbn_written = True
                        logging.info(f"        🔧 ISBN added: {a_i} (no print ISBN found; audio edition, Audible){' (DRY_RUN, not saved)' if DRY_RUN else ''}")

                if 'lock_description' not in tags:
                    cur_desc = meta.get('description') or ''  # ABS sends null for empty descriptions
                    old_blocks = parse_rating_block(cur_desc)
                    if (hc_wrong or hc_kin_) and not source_lines('Hardcover', hc_data) and old_blocks.pop('Hardcover', None):  # F392 (round 30): also when the right book has no ratings yet  # 2026-11-27 The Remaining: Trust kept the rejected book's 4.5
                        logging.info("        🧹 Old Hardcover rating removed: it belonged to another book")
                    # F185 (parallel review 2026-12-02): the rejected product's (or the replaced ASIN's) Audible line was put back from the old block
                    if locals().get('gr_gone_') and old_blocks.pop('Goodreads', None): logging.info("        🧹 Old Goodreads rating removed: its page is another book")  # F274
                    if (aud_rejected_ or ((asin_from_search or asin_switched_) and not source_lines('Audible', aud_data))) and old_blocks.pop('Audible', None):
                        logging.info("        🧹 Old Audible rating removed: it belonged to another product")
                    # Empty description (apart from our rating block): use Audible's summary
                    # code loop 2026-11-30 (F93): lock_metadata = 'only ratings' (README): the rating block is renewed, the text itself stays
                    body_lock_ = 'lock_metadata' in tags
                    summary = (aud_data or {}).get('summary') if not skip_meta and not body_lock_ else None
                    base_desc = cur_desc
                    # F352: a book imported without a language took no text at all (b_lang None rejected every English text): Audible's language
                    kept_f89_ = False
                    if aud_data and aud_data.get('asin') == asin and not aud_data.get('related_edition'): index_summary(aud_data)  # F353 / F356: only this book's own product
                    own_ = strip_rating_block(cur_desc)
                    # F353: no ABS language -> the language of the book's OWN text first (a German text must not give way to an English one),
                    # Audible's only when the own text says nothing
                    b_lang = map_language(meta.get('language') or lang) or (map_language(((aud_data or {}).get('meta_raw') or {}).get('language'))
                                                                          if aud_data and same_recording(abs_dur, meta.get('narrators'), aud_data) else None) \
                        or (text_language(own_) if own_ and len(_plain_text(own_)) >= DESC_MIN_LEN else None) \
                        or map_language(((aud_data or {}).get('meta_raw') or {}).get('language'))  # F356: the same recording's language first
                    t_raw_ = (aud_data or {}).get('title_raw') or ''
                    aud_ok = bool(summary and aud_data and not aud_data.get('related_edition')
                                  and (same_recording(abs_dur, meta.get('narrators'), aud_data) or title_similarity(title, t_raw_) >= 0.7
                                       # F352: 'Changes: The Dresden Files, Book 12' is 'Changes' (the series label is no title difference)
                                       or title_similarity(title, re.sub(r'(?i):\s*[^:]*,\s*(?:book|volume|vol\.?)\s*\d+(?:\.\d+)?\s*$', '', t_raw_)) >= 0.9))
                    aud_good = aud_ok and len(_plain_text(summary)) >= DESC_MIN_LEN and text_language(summary) in (None, b_lang)
                    if aud_good and own_ and len(_plain_text(own_)) >= DESC_MIN_LEN and _sum_norm(own_) != _sum_norm(summary) and (dup_ := summary_of_other_asin(asin)):
                        # user 2026-11-30 (F89): Audible's summary of this ASIN is the text of another library book ('The Rise of Endymion'
                        # carries 'The Fall of Hyperion''s blurb, Bookworm P1V2 = V3's) - the book's own text stays
                        logging.info(f"        ℹ️ Description kept: Audible's summary is the text of '{dup_}' too")
                        aud_good = False; kept_f89_ = True  # F352: the own text stays - also against Hardcover / the junk rule
                    if aud_good and _sum_norm(own_) != _sum_norm(summary):  # text only: Audible's <p> vs ABS's <br> is no difference
                        # user 2026-11-16: Audible's text of the verified recording wins when it has a minimum length (lock_description keeps
                        # an own text); before, an existing long text was never replaced (274 books had texts of other editions / sources)
                        base_desc = summary
                        stats['desc_filled'] += 1
                        logging.info(f"        📝 Description replaced by Audible's summary ({'was empty' if not own_ else 'Audible wins'})")
                    elif summary and ov.get('identity') and ov.get('asin') == asin and normalize_desc(strip_rating_block(cur_desc)) != normalize_desc(summary) \
                            and key not in IDENTITY_DESC:
                        base_desc = summary  # the old text describes the other book (identity confirmed by the user)
                        id_desc_mark_ = True  # once: a later own text stays - F496: saved only after the description write succeeded
                        logging.info("        📝 Description replaced with Audible's summary (ASIN of another book confirmed by you)")
                    elif summary and not strip_rating_block(cur_desc):
                        base_desc = summary
                        stats['desc_filled'] += 1
                        logging.info("        📝 Empty description filled with Audible summary")
                    elif summary and aud_data and not aud_data.get('related_edition') and (same_recording(abs_dur, meta.get('narrators'), aud_data)
                                                                                    or title_similarity(title, aud_data.get('title_raw') or '') >= 0.7) \
                            and (other_d := description_of_other_book(strip_rating_block(cur_desc), asin, title)):
                        base_desc = summary  # provably not the user's own text: another book's summary
                        stats['desc_filled'] += 1
                        logging.info(f"        📝 Description replaced by Audible's summary (it was the description of '{other_d}')")
                    elif summary and aud_data and not aud_data.get('related_edition') and (key in SHARED_DESC or desc_language_wrong(strip_rating_block(cur_desc), summary, meta.get('language') or lang)) \
                            and (same_recording(abs_dur, meta.get('narrators'), aud_data) or title_similarity(title, aud_data.get('title_raw') or '') >= 0.7) \
                            and normalize_desc(strip_rating_block(cur_desc)) != normalize_desc(summary):
                        # description loop 2026-11-15: the same text as ANOTHER library book (Dragon Heart 1 = 4, Shield Hero 1 = 3 = 4: series task
                        # list) or a text in another language than the book (English text on 'Der Hobbit') -> this recording's Audible summary
                        base_desc = summary
                        stats['desc_filled'] += 1
                        logging.info(f"        📝 Description replaced by Audible's summary ({'another book of the library has the same text' if key in SHARED_DESC else 'the text was in another language'})")
                    elif summary and aud_data and not aud_data.get('related_edition') and description_is_reviews(strip_rating_block(cur_desc)) \
                            and (same_recording(abs_dur, meta.get('narrators'), aud_data) or title_similarity(title, aud_data.get('title_raw') or '') >= 0.7):
                        base_desc = summary  # only reader reviews, no description (2026-11-16)
                        stats['desc_filled'] += 1
                        logging.info("        📝 Description replaced by Audible's summary (the text was only reader reviews)")
                    elif summary and (why_d := description_replaceable(strip_rating_block(cur_desc), summary)):
                        base_desc = summary  # user rule 2026-11-03: only a provably truncated / very short text, never an own long one
                        stats['desc_filled'] += 1
                        logging.info(f"        📝 Description replaced by Audible's complete summary ({why_d})")
                    # F395 (round 31): an Audible product read from the web page (API down) carries no summary - 'no usable Audible text'
                    # is not known then: no Hardcover text and no junk emptying in this run ('Syl: Nucleus' 2026-11-24)
                    aud_web_ = bool(aud_data) and 'summary' not in aud_data
                    hc_desc = hc_description_ok(hc_data, title, b_lang, authors) if not aud_good and not aud_web_ and not kept_f89_ and base_desc == cur_desc and not body_lock_ \
                        and not (aud_data or {}).get('related_edition') else ''  # F554 (round 91): a related edition hides this recording's own Audible text
                    if hc_desc and _sum_norm(own_) != _sum_norm(hc_desc):
                        # user 2026-11-16: Hardcover's text as fallback when Audible has nothing usable (no product, < 200 characters)
                        base_desc = hc_desc
                        stats['desc_filled'] += 1
                        logging.info("        📝 Description from Hardcover (Audible has no usable text for this book)")
                    elif rt_only_skip_ and not aud_good and not kept_f89_ and not hc_desc and base_desc == cur_desc and not body_lock_ and aud_data \
                            and not aud_data.get('related_edition') and aud_data.get('asin') == asin and not asin_from_search \
                            and (why_p_ := ('it was empty' if not own_ else 'it was only a series stub' if description_stub(own_) else description_junk(own_))) \
                            and len(_plain_text(rt_s_ := str(aud_data.get('summary') or ''))) >= DESC_MIN_LEN and text_language(rt_s_) in (None, b_lang) \
                            and title_similarity(title, aud_data.get('title_raw') or '') >= 0.9 \
                            and not volume_conflict(title, aud_data.get('title_raw'), aud_data.get('subtitle_raw')) \
                            and match_author(authors, ', '.join(aud_data.get('authors_raw') or [])) is True \
                            and narr_keys(meta.get('narrators')) & narr_keys(aud_data.get('narrators_raw')) and not summary_of_other_asin(asin):
                        # F625 (description loop round 1, 2026-12-08): 'First Meetings' (5 h 15 vs 6 h 20) and 'The Great Cleric: Volume 5'
                        # stayed EMPTY - the runtime check skipped the summary of the book's own ASIN. A text that is no description
                        # (empty / a series stub / a note) takes it when Hardcover has none: same ASIN, title, author and narrator
                        base_desc = rt_s_
                        stats['desc_filled'] += 1
                        logging.info(f"        📝 Description from Audible's summary of the same title ({why_p_}; runtime differs, same author and narrator)")
                    elif not aud_good and not aud_web_ and not kept_f89_ and not hc_desc and base_desc == cur_desc and not body_lock_ and (why_j := description_junk(own_)):
                        # user 2026-11-16: neither source has a text and the existing one is no description at all -> empty
                        base_desc = ''
                        logging.info(f"        📝 Description emptied: {why_j}, and neither Audible nor Hardcover has a text")
                    if not summary and not hc_desc and not skip_meta and (l_own := text_language(strip_rating_block(cur_desc))) \
                            and map_language(meta.get('language') or lang) in _LANG_WORDS and l_own != map_language(meta.get('language') or lang):
                        # 2026-11-16: French text on the English 'Malice' (recording not on Audible): nothing to replace it with -> review list
                        logging.info(f"        ⚠️ The description is in {l_own}, the book in {map_language(meta.get('language') or lang)} - no Audible text for this recording: review list")
                        add_review(key, title, 'description', l_own, f"description is in {l_own} - please replace it in ABS (no {map_language(meta.get('language') or lang)} text on Audible for this recording)")
                    if not summary and base_desc == cur_desc and (other_d := description_of_other_book(strip_rating_block(cur_desc), asin, title)):  # a text set above replaced it
                        logging.info(f"        ⚠️ The description is the one of '{other_d}' and Audible has no summary for this book: review list")
                        add_review(key, title, 'description', other_d, f"description belongs to '{other_d}' - Audible has no text for this book, please replace it in ABS")
                    fresh_ = {'Audible': aud_data, 'Goodreads': gr_data, 'Hardcover': hc_data}
                    for src_ in [s_ for s_ in list(fresh_) if rating_removed(key, s_)]:  # F237: 'remove ratings' holds until the source is due again
                        fresh_[src_] = None; old_blocks.pop(src_, None)
                    links_ = cached_rating_urls(key, asin)  # F637: pages of recycled lines (caches; fresh lines carry their own)
                    final_desc = build_description(base_desc, fresh_, old_blocks, links_)
                    if base_desc != cur_desc and undone_before(key, 'description', final_desc):
                        logging.info("        ↩️ Description text kept: you undid this text before (only the rating block is renewed)")  # F236
                        final_desc = build_description(cur_desc, fresh_, old_blocks, links_)

                    has_aud = bool(aud_data and int(aud_data.get('count', 0)) > 0)
                    has_gr = bool(gr_data)
                    parts = [n for n, ok in (("Audible", has_aud), ("Goodreads", has_gr), ("Hardcover", bool(source_lines('Hardcover', hc_data)))) if ok]

                    if normalize_desc(final_desc) == normalize_desc(cur_desc):
                        logging.info(f"      -> ✅ Description already up to date ({', '.join(parts) or 'no ratings'})")
                        if has_aud or has_gr: stats['success'] += 1
                    elif abs_update(iid, key, title, {'description': final_desc}, meta, 'ratings'):
                        if id_desc_mark_ and not DRY_RUN:
                            with IO_LOCK: IDENTITY_DESC.add(key); rw_json(IDENTITY_DESC_FILE, sorted(IDENTITY_DESC))
                        logging.info(f"      -> ✅ {'WOULD UPDATE (DRY_RUN)' if DRY_RUN else 'SUCCESS'}: ratings block ({', '.join(parts) or 'data cleaned'})")
                        if has_aud or has_gr: stats['success'] += 1
                    else: stats['failed'] += 1
                else:
                    logging.info("      -> 🔒 Description Update Skipped (Locked)")
                    has_aud = bool(aud_data and int(aud_data.get('count', 0)) > 0)
                    has_gr = bool(gr_data)
                    if has_aud or has_gr: stats['success'] += 1

                update_report("audible", key, title, authors[0] if authors else "", asin, "Not found", has_aud)
                update_report("goodreads", key, title, authors[0] if authors else "", meta.get('isbn'), "Not found", has_gr)
                
                no_ratings_yet = bool(aud_data and aud_data.get('page_ok') and not has_aud)
                # per-source state (source_state.json): Audible found -> the book is done for Audible; a missing Goodreads/Hardcover
                # rating is asked again on its own (next day, 5 misses -> pause), see the rating-only passes in build_queue
                if has_aud:
                    if not rating_removed(key, 'audible'): sst_record(key, 'audible', 'found', aud_facts=aud_data)  # F514/F532: only the mark is kept
                    if GOODREADS_ENABLED and not has_gr and gr_status != 'fresh':
                        stats['gr_missing'] += 1; logging.info(f"      -> ℹ️ Audible OK, Goodreads {gr_status.replace('_', ' ')}.")
                    record_attempt(key, history, failed, recheck, complete=True)
                elif no_ratings_yet:  # on Audible, no ratings yet: asked again next day, after 5 tries paused until REFRESH_DAYS
                    stats['no_ratings_yet'] += 1
                    # F555 (round 92): the product's facts (release date) also without ratings - the new-release interval needs them
                    sst_record(key, 'audible', 'not_found', None, aud_facts=aud_data if (aud_data or {}).get('asin') == asin and not (aud_data or {}).get('related_edition') else None)
                    record_attempt(key, history, failed, recheck)
                else:
                    if aud_rejected_ or aud_other_book_:
                        # F533 (round 71): the rejected product's snapshot is no source any more (rating-only passes searched Hardcover with it)
                        with IO_LOCK: (SOURCE_STATE.get(key) or {}).pop('aud', None)
                        sst_record(key, 'audible', 'not_found', None)
                    if LOOKUP_HITS.get('audible') == 0 and not aud_data and not ov.get('asin'):
                        # negative cache (task): every search in every store answered with NO product at all -> surely not on Audible:
                        # no 5 daily attempts, the next check is after REFRESH_DAYS
                        logging.info(f"      -> 🗂️ Not on Audible (no search result in any store): next check in {REFRESH_DAYS} days")
                        record_attempt(key, history, failed, recheck, complete=True)
                    else:
                        logging.warning(f"      -> ⚠️ No Audible data (Audible: {has_aud}, GR: {has_gr})")
                        record_attempt(key, history, failed, recheck)

                # ISO code -> language name ('eng' -> 'English') also for books without a metadata sync (not found / other edition):
                # a pure spelling change, journaled, lock_language respected (audit 2026-11-09: 24 books kept 'eng'/'deu')
                lang_now = str(meta.get('language') or '').strip()
                if lang_now and lang_now.lower() in LANGUAGE_MAP and LANGUAGE_MAP[lang_now.lower()] != lang_now and 'lock_language' not in tags \
                        and book_lang_allowed(lang_now) \
                        and 'language' not in (locals().get('abs_updates') or {}) and not ov.get('ignore'):
                    if abs_update(iid, key, title, {'language': LANGUAGE_MAP[lang_now.lower()]}, meta, 'language_code'):
                        logging.info(f"        🛠️ Language: '{lang_now}' -> '{LANGUAGE_MAP[lang_now.lower()]}' (code spelled out)")
                # F436 (user decision 2026-12-03): a book WITHOUT a language that got none from Audible (no ASIN, other edition, metadata
                # skipped) takes the language of its first author's other library books - 3 or more, all in one language; an other
                # edition's language must be that one too. Journaled, lock_language respected
                elif not lang_now and not meta.get('language') and 'lock_language' not in tags and not ov.get('ignore') \
                        and 'language' not in (locals().get('abs_updates') or {}) \
                        and (al_ := author_language_sure(lib_id, authors)) and book_lang_allowed(al_):
                    rl_ = map_language(((aud_data or {}).get('meta_raw') or {}).get('language')) if (aud_data or {}).get('related_edition') else None
                    tl_ = text_language(' '.join(str(x or '') for x in (title, meta.get('subtitle'), re.sub(r'<[^>]+>', ' ', str(meta.get('description') or '')))))
                    if rl_ and rl_ != al_:
                        logging.info(f"        ℹ️ Language not set: the other edition is {rl_}, the author's other books are {al_}")
                    elif tl_ and map_language(tl_) and map_language(tl_) != al_:  # F438 (round 35): the book's own text says another language
                        logging.info(f"        ℹ️ Language not set: the book's text is {map_language(tl_)}, the author's other books are {al_}")
                    elif abs_update(iid, key, title, {'language': al_}, meta, 'author_language'):
                        meta['language'] = al_
                        logging.info(f"        🛠️ Language: -> '{al_}' (all other books of {authors[0]} in the library){' (DRY_RUN, not saved)' if DRY_RUN else ''}")

                # Result for the web UI dashboard / problem list
                if aud_data and aud_data.get('related_edition'):
                    status, reason = 'other_edition', f"Ratings of another edition ({aud_data.get('asin')}), ASIN not available anymore"
                elif has_aud: status, reason = 'ok', ''
                elif no_ratings_yet: status, reason = 'no_ratings_yet', 'On Audible, but no ratings yet'
                elif not asin:
                    status, reason = 'not_found', 'No ASIN and no match found on Audible'
                    if MATCH_CHAPTERS and abs_dur and len((item_data.get('media') or {}).get('chapters') or []) <= 1 and 'lock_chapters' not in tags:
                        add_review(key, title, 'chapters', 'no chapters', "the book has no chapters and no Audible product to take them from - add them in ABS (Edit > Chapters)")
                elif aud_data is None: status, reason = 'not_found', 'ASIN not available in any Audible store, no replacement found'
                else: status, reason = 'not_found', 'No ratings found on Audible'
                notes = []
                if skip_meta: notes.append('metadata skipped (Audible data does not fit this book)')
                if GOODREADS_ENABLED and not has_gr and gr_status not in ('deferred', 'fresh'): notes.append(f"Goodreads {gr_status.replace('_', ' ')}")
                if HARDCOVER_ENABLED and not hc_data and hc_status != 'fresh': notes.append(f"Hardcover {hc_status.replace('_', ' ')}")
                if ov.get('ignore'): status = 'ignored'
                # user 2026-11-24: co-author entries are no longer raised (added automatically) and chapters set in ABS or by this run
                # end a 'no chapters' entry - both go from the list when this run checked them
                review_sweep(key, {'asin', 'title', 'series', 'tmpfile', 'duplicate_file'} |  # F217: an ABS duplicate fixed by a rescan leaves the list
                              ({'hardcover'} if HARDCOVER_ENABLED and hc_status != 'fresh' else set())  # F82: tmpfile
                             | ({'authors'} if aud_data and aud_data.get('meta_raw') and not skip_meta else set())
                             | ({'chapters'} if ch_done_ or len((item_data.get('media') or {}).get('chapters') or []) > 1 else set())
                             # loop 2026-11-29 (The Last Threshold, Charon's Claw: 110 min shorter than Audible, own chapters fine): the entry
                             # only goes when the file is as long as Audible's edition too (the 5 min of the check), not because its chapters fit
                             | ({'incomplete'} if ch_checked_ and not ch_incomplete_ and not ((aud_data or {}).get('runtime_sec') and abs_dur
                                                                                               and abs_dur < aud_data['runtime_sec'] - 300) else set())
                             | ({'too_long'} if ch_checked_ and dup_settled_ else set())  # F638: the file's pauses repeat nothing (or it is not longer)
                             | ({'description'} if 'lock_description' not in tags else set()), chapters_written=bool(ch_done_))  # F403; the description step runs for every unlocked book
                if ch_checked_ and not ch_incomplete_ and not ch_dup_ and (ch_done_ or not chapters_poor((item_data.get('media') or {}).get('chapters') or [], abs_dur)):
                    # 2026-11-26: the file (e.g. replaced by the chain) has fitting chapters now; 'incomplete' only goes when it is as long as Audible's
                    rt_ = (aud_data or {}).get('runtime_sec')
                    redownload_clear(key, None if (rt_ and abs_dur and abs_dur >= rt_ - 300) else {'chapters'})
                cert, cert_parts = certainty_score(search_title, authors, meta.get('narrators') or [], abs_dur, meta.get('publisher'), meta.get('publishedYear'),
                                                   meta.get('series') or [], aud_data, hc_data, asin_from_search,
                                                   any(x.get('key') == key and x.get('status', 'open') == 'open' for x in (rw_json(REVIEW_FILE) or []) if isinstance(x, dict)))
                set_result(key, lib_id, iid, meta.get('title') or title, authors, asin, status, reason,  # F531 (round 70): the title ABS has now
                           {'notes': notes, 'certainty': cert, 'certainty_parts': cert_parts, 'domain': (aud_data or {}).get('domain'), 'goodreads': (gr_data or {}).get('url') or (None if gr_status == 'not_found' else (RESULTS.get(key) or {}).get('goodreads') or GR_CACHE.get(key)),  # scans never ask Goodreads (background mode): keep the known page
                            'hardcover': ((hc_data or {}).get('url') or (RESULTS.get(key) or {}).get('hardcover')) if hc_status == 'fresh' else (hc_data or {}).get('url'), 'compare': compare_view(meta.get('title') or title, authors, meta, abs_dur, aud_data, hc_data),
                            'asin_source': 'manual' if ov.get('asin') else ('search' if asin_from_search else ('ABS (confirmed)' if asin else '')), 'hc_source': (hc_data or {}).get('source'),
                            'evidence': (LAST_MATCH.get('evidence') or []) if asin_from_search else [],
                            'locks': sorted(t for t in item_tags(item_data) if t.startswith('lock_'))})

                consecutive_rl = 0
                break 

            except RateLimitException as e:
                with IO_LOCK: consecutive_rl += 1
                book_rl += 1
                logging.warning(f"🛑 Rate Limit DETECTED: {e}")
                if e.is_hard or consecutive_rl >= MAX_CONSECUTIVE_RL or book_rl >= MAX_CONSECUTIVE_RL:  # F365: also per book 
                    logging.error("🛑 ABORTING script due to Rate Limits."); stats['aborted_ratelimit'] = True; rl_abort_ = True; break
                log_pause(((item.get('media') or {}).get('metadata') or {}).get('title'), f"rate limit ({e}), attempt {consecutive_rl}", RECOVERY_PAUSE * consecutive_rl)
                time.sleep(RECOVERY_PAUSE * consecutive_rl)
            except Exception as e:
                logging.exception(f"Item Error: {e}"); stats['failed'] += 1
                if isinstance(e, requests.exceptions.RequestException): stats['failed_transient'] += 1  # network: retried next run (warning, not error)
                # Count the crash as a strike so broken items don't block the batch forever
                record_attempt(f"{lib_id}_{item['id']}", history, failed, recheck)
                set_result(f"{lib_id}_{item['id']}", lib_id, item['id'], (item.get('media') or {}).get('metadata', {}).get('title') or item['id'],
                           [], None, 'error', f"{type(e).__name__}: {e}")
                break

        if not rl_abort_ and not net_guard.book_failed():  # F519: processed in this run - its manual update is done
            with IO_LOCK: BOOK_DONE.add(f"{lib_id}_{item['id']}")
        if cover_job and COVERS_TO_METADATA:  # no cover from Audible set in this run and ABS still reads the book folder's image: copy it to /metadata
            try: cover_to_metadata(*cover_job)
            except Exception as e: logging.warning(f"        ⚠️ Cover copy to ABS metadata failed: {e}")
        if stats['aborted_ratelimit']: return
        if not needs_sleep: return
        # Requests are throttled per source (MIN_INTERVAL); this pause is only an optional extra.
        sleep_dur = BASE_SLEEP + (random.uniform(0, min(1.0, BASE_SLEEP / 2)) if BASE_SLEEP else 0)
        if search_penalty: sleep_dur += SEARCH_PENALTY_SLEEP
        if sleep_dur > 0: time.sleep(sleep_dur)

    run_books(work_queue, one)
    if SECOND_PASS:
        again = [dict(it, _second_pass=True) for it in SECOND_PASS]; SECOND_PASS.clear()
        logging.info(f"   🔁 {len(again)} book(s) got their ASIN from Hardcover: metadata synced now (second pass)")
        for i_, it_ in enumerate(again): one(total + i_, it_)

def _author_lane(item):
    """Books of the same primary author always go through the same worker, one after another: two copies of one book
    can never pass the duplicate-ASIN/ISBN guard at the same moment."""
    md = (item.get('media') or {}).get('metadata') or {}
    a = md.get('authorName') or ', '.join(x.get('name', '') if isinstance(x, dict) else str(x) for x in (md.get('authors') or []))
    a = name_key((a or '').split(',')[0])  # F125: an author in another script got '' -> a lane per BOOK (his copies could run at once)
    return a or f"_{item.get('id')}"

def run_books(work_queue, one):
    """Run one(idx, item) for every book: WORKERS threads; groups of the same author stay in one thread, in queue order."""
    if WORKERS <= 1 or len(work_queue) < 2:
        RUN_T0[0] = time.time(); DONE_TS.clear()
        for idx, item in enumerate(work_queue):
            one(idx, item)
            if stats['aborted_ratelimit']: break
        return
    groups = {}
    BOOKS_DONE[0] = 0; RUN_T0[0] = time.time(); DONE_TS.clear()
    for idx, item in enumerate(work_queue): groups.setdefault(_author_lane(item), []).append((idx, item))
    jobs = _queue_mod.Queue()
    for g in sorted(groups.values(), key=lambda g: g[0][0]): jobs.put(g)  # keep the (random) queue order as far as possible
    def worker():
        _TL.stats = {}
        try:
            while not stats['aborted_ratelimit']:
                try: g = jobs.get_nowait()
                except _queue_mod.Empty: break
                for idx, item in g:
                    scan_gate()  # an ABS library scan started meanwhile (cron every 30 min): pause the writes until it is done
                    _TL.logbuf = []
                    try: one(idx, item)
                    finally:
                        if LOG_ROUTER: LOG_ROUTER.flush_book()
                        _TL.logbuf = None
                    if stats['aborted_ratelimit']: break
        finally:
            stats.merge(_TL.stats); _TL.stats = None
    threads = [threading.Thread(target=worker, name=f"book-worker-{i+1}", daemon=True) for i in range(min(WORKERS, len(groups)))]
    wait_for_abs_scan('the book step')
    logging.info(f"Parallel: {len(threads)} workers for {len(work_queue)} books ({len(groups)} author groups); max. 1 request at a time per host")
    for t in threads: t.start()
    for t in threads: t.join()

def log_run_header():
    logging.info("=" * 60)
    logging.info(f"ABS Ratings run {RUN_ID}{'  ***  DRY RUN: nothing is written to ABS  ***' if DRY_RUN else ''}")
    if os.getenv('CODE_VERSION'): logging.info(f"Code version: {os.getenv('CODE_VERSION')}")
    logging.info(f"Libraries: {', '.join(LIBRARY_IDS)} | Batch: {MAX_BATCH_SIZE} | Refresh: {REFRESH_DAYS}d | Sleep: {BASE_SLEEP}s")
    logging.info(f"Audible API: {USE_AUDIBLE_API} | Goodreads: {'on' if GOODREADS_ENABLED else 'OFF'} | Intervals: {MIN_INTERVAL} | Goodreads budget: {GOODREADS_MAX_PER_RUN or 'unlimited'}")
    logging.info(f"Hardcover: {'on' if HARDCOVER_ENABLED else ('OFF' if HARDCOVER_TOKEN else 'OFF (no token)')} | Rating block order: {', '.join(RATING_ORDER)}")
    logging.info(f"Runtime tolerance: {RUNTIME_TOLERANCE_PCT}% and {RUNTIME_TOLERANCE_MIN}min | Covers: {FILL_COVERS} | Genre language: {GENRE_LANGUAGE}")
    logging.info(f"Series merge: {SERIES_MERGE} (lock after merge: {SERIES_LOCK_AFTER_MERGE}) | Author normalize: {AUTHOR_NORMALIZE} | Library report: {LIBRARY_REPORT} | Series only: {SERIES_ONLY}")
    logging.info(f"Change journal: {PLANNED_FILE if DRY_RUN else CHANGES_FILE}")
    logging.info("=" * 60)

def log_run_summary(start_time, series_result):
    dur = format_time((datetime.now() - start_time).total_seconds())
    s = stats
    hc = HC_STATE
    hc_line = (f"Hardcover: found {s['hc_found']} | not found {s['hc_missing']} | requests {hc['requests']}"
               + (f" (daily limit left: {hc['daily_left']})" if hc['daily_left'] is not None else '') + (f" (limit reset: {hc['reset']})" if hc.get('reset') else '')
               + (f" | stopped: {hc['disabled']}" if hc['disabled'] else '')) if HARDCOVER_ENABLED else "Hardcover: off"
    lines = [
        f"Books processed: {s['processed']} (skipped/locked: {s['skipped']}, manual updates: {s['manual_retrigger']}, re-checks: {s['recheck']})",
        f"Ratings {'to write' if DRY_RUN else 'written'}: {s['success']} | Audible without ratings yet: {s['no_ratings_yet']} | Goodreads missing: {s['gr_missing']} (deferred: {s['gr_deferred']})",
        f"ASINs found: {s['asin_found']} | Ratings from another edition: {s['other_edition']} | Metadata updated: {s['meta_updated']} | Covers added: {s['cover_added']} | Chapters: {s.get('chapters', 0)} | Descriptions filled: {s['desc_filled']} | ISBNs added: {s['isbn_added']}",
        f"Series merges: {series_result.get('merges', 0)} ({series_result.get('books_changed', 0)} books {'would change' if DRY_RUN else 'changed'}) | "
        f"Author spellings unified: {series_result.get('author_fixes', 0)} ({series_result.get('authors_changed', 0)} books)",
        hc_line,
        f"Errors: {s['failed']}{' | Goodreads blocked' if GR_STATE['blocked'] else ''}{' | ABORTED (rate limit)' if s['aborted_ratelimit'] else ''}",
        *([f"SOURCE PROBLEM: {'; '.join(f'{k}: {v}' for k, v in SOURCE_DOWN.items())}"] if SOURCE_DOWN else []),
        f"Duration: {dur}",
    ]
    logging.info("=" * 60)
    logging.info(f"SUMMARY{' (DRY RUN - nothing was changed)' if DRY_RUN else ''}")
    for l in lines: logging.info("  " + l)
    if DRY_RUN: logging.info(f"  Planned changes: {PLANNED_FILE}")
    else: logging.info(f"  Undo this run: python3 abs_undo.py --run {RUN_ID} --apply")
    logging.info("=" * 60)
    logging.debug(f"Raw stats: {stats}")

def create_abs_backup():
    """Ask ABS to create a backup before a real run (ABS: Settings -> Backups). Returns True on success. A failed backup STOPS the
    real run (it was requested, so nothing is written without it); set ABS_BACKUP=false to run consciously without one."""
    try:
        # at most one backup per ABS_BACKUP_HOURS (user 2026-11-10: 6 run backups in one day pushed every older backup out of ABS's
        # keep-limit; the journal undoes single runs, the backup is for disasters - a fresh one per day is enough)
        try:
            bl = abs_session.get(f"{ABS_URL}/api/backups", timeout=30).json().get('backups') or []
            newest = max((float(b_.get('createdAt') or 0) for b_ in bl), default=0) / 1000
            if newest and time.time() - newest < ABS_BACKUP_HOURS * 3600:
                logging.info(f"💾 ABS backup skipped: the newest is {(time.time() - newest) / 3600:.1f} h old (one per {ABS_BACKUP_HOURS:g} h).")
                return True
        except Exception as e: logging.debug(f"backup list not read ({e}): creating one")
        r = abs_session.post(f"{ABS_URL}/api/backups", timeout=600)
        if r.status_code == 200: logging.info("💾 ABS backup created before this run."); return True
        logging.error(f"💾 ABS backup failed (HTTP {r.status_code}): {r.text[:150]}")
    except requests.RequestException as e:
        logging.error(f"💾 ABS backup failed: {e}")
    return False

def fail_early(log_file, start_time, msg):
    """Log a fatal start-up error and hand it to the Unraid notification."""
    logging.error(msg)
    stats['failed'] += 1
    write_env_file(log_file, start_time, error=msg)
    logging.info(f"Debug bundle (send this one for troubleshooting): {os.path.join(LOG_DIR, 'debug_latest.log')}")
    write_debug_bundle(log_file)

DEBUG_ENV_KEYS = ['ABS_URL', 'LIBRARY_IDS', 'GOODREADS_ENABLED', 'BATCH_SIZE', 'SLEEP_TIMER', 'REFRESH_DAYS', 'DRY_RUN', 'SERIES_ONLY', 'GOODREADS_MAX_PER_RUN',
                  'LOG_LEVEL', 'TZ', 'CODE_VERSION', 'USE_AUDIBLE_API', 'AUDIBLE_API_INTERVAL', 'AUDIBLE_WEB_INTERVAL', 'GOODREADS_INTERVAL',
                  'GR_BLOCK_COOLDOWN', 'GR_MAX_COOLDOWNS', 'RUNTIME_TOLERANCE_PCT', 'RUNTIME_TOLERANCE_MIN', 'FILL_COVERS', 'GENRE_LANGUAGE',
                  'SERIES_MERGE', 'SERIES_LOCK_AFTER_MERGE', 'AUTHOR_NORMALIZE', 'LIBRARY_REPORT', 'NO_RATINGS_RECHECK_DAYS',
                  'GR_MISSING_RECHECK_DAYS', 'SEARCH_PENALTY_SLEEP', 'ABS_TIMEOUT',
                  'HARDCOVER_ENABLED', 'HARDCOVER_INTERVAL', 'HARDCOVER_PAID', 'GR_BOOK_PAGES', 'GOODREADS_PAGES_PER_RUN', 'GR_IMPERSONATE', 'WORKERS', 'REMOVE_RATINGS', 'RATING_ICONS', 'RATING_LABELS', 'RATING_POSITION', 'RATING_LINKS', 'RATING_MIN_COUNT', 'GENRE_RULES', 'RUN_MODE', 'MAINTAIN_SAMPLE', 'MANUAL_LOCK_TAG', 'RATING_ORDER', 'EMBED_NEW_BOOKS', 'QUICK_RUN']  # never API_TOKEN

def write_debug_bundle(log_file):
    """One file with everything needed for troubleshooting: settings (no token), the run log, all changes
    of this run, the library report summary and the state files. logs/debug_<run>.log + debug_latest.log."""
    def short(v, n=300):
        t = v if isinstance(v, str) else json.dumps(v, ensure_ascii=False)
        t = (t or '').replace('\n', ' ')
        return t if len(t) <= n else t[:n] + f"... [{len(t)} chars]"
    out = [f"=== ABS RATINGS DEBUG BUNDLE ===", f"Run: {RUN_ID} | Created: {datetime.now().isoformat(timespec='seconds')} | DRY_RUN: {DRY_RUN}", ""]
    out.append("=== SETTINGS ===")
    out += [f"{k}={os.getenv(k)}" for k in DEBUG_ENV_KEYS if os.getenv(k) is not None]
    out.append(f"API_TOKEN set: {bool(API_TOKEN)} (length {len(API_TOKEN or '')}) | HARDCOVER_TOKEN set: {bool(HARDCOVER_TOKEN)}")
    out.append("")
    out.append("=== RUN LOG ===")
    try:
        for h in logging.getLogger().handlers: h.flush()
        with open(log_file, encoding='utf-8') as f: out.append(f.read().rstrip())
    except OSError as e: out.append(f"(log not readable: {e})")
    out.append("")
    jf = PLANNED_FILE if DRY_RUN else CHANGES_FILE
    out.append(f"=== CHANGES OF THIS RUN ({'planned, DRY_RUN' if DRY_RUN else 'applied'}) ===")
    try:
        # improvement 2026-12-01 (I1): only lines naming this run are parsed (the journal has 100+ MB - every line was json-parsed)
        tag_ = f'"run": "{RUN_ID}"'
        with open(jf, encoding='utf-8', errors='replace') if os.path.exists(jf) else open(os.devnull, encoding='utf-8') as f_:
            entries = []
            for l in f_:  # F543 (round 78): one torn line emptied the whole summary list - skipped alone
                if tag_ not in l: continue
                try: e = json.loads(l)
                except ValueError: continue
                if isinstance(e, dict) and e.get('run') == RUN_ID: entries.append(e)
    except (OSError, ValueError) as e: entries = []; out.append(f"(journal not readable: {e})")
    counts = defaultdict(int)
    for e in entries: counts[f"{e['source']}/{e['field']}"] += 1
    out.append("Counts: " + (", ".join(f"{k}: {v}" for k, v in sorted(counts.items())) or "none"))
    for e in entries[:20000]:
        n = 200 if e['field'] == 'description' else 300
        out.append(f"[{e['source']}] {e['title']} | {e['field']}: {short(e['old'], n)} -> {short(e['new'], n)}")
    if len(entries) > 20000: out.append(f"... {len(entries) - 20000} more changes in {jf}")
    out.append("")
    out.append("=== LIBRARY REPORT (summary) ===")
    try:
        rep_ = json.load(open(os.path.join(REPORT_DIR, 'library_report.json'), encoding='utf-8'))
        rep_['missing'] = {k: f"{len(v)} books" + (f" (e.g. {', '.join(v[:5])})" if v else '') for k, v in rep_.get('missing', {}).items()}
        out.append(json.dumps(rep_, indent=1, ensure_ascii=False))
    except (OSError, ValueError): out.append("(no library report)")
    out.append("")
    out.append("=== STATE FILES ===")
    for name, path in [('history', HISTORY_FILE), ('failed', FAILED_FILE), ('recheck', RECHECK_FILE), ('goodreads cache', GR_CACHE_FILE), ('hardcover cache', HC_CACHE_FILE),
                       ('series aliases', SERIES_ALIASES_FILE), ('series index', SERIES_INDEX_FILE)]:
        d = rw_json(path)
        size = sum(len(v) for v in d.values()) if name.startswith('series') and isinstance(d, dict) else len(d)
        out.append(f"{name}: {size} entries")
    if SERIES_ALIASES: out.append("series aliases: " + json.dumps(SERIES_ALIASES, ensure_ascii=False))
    text = "\n".join(out) + "\n"
    for path in (os.path.join(LOG_DIR, f"debug_{RUN_ID}.log"), os.path.join(LOG_DIR, "debug_latest.log")):
        try:
            with open(path, 'w', encoding='utf-8') as f: f.write(text)
        except OSError as e: logging.error(f"Debug bundle not written: {e}")

def main():
    start_time = datetime.now()
    log_file = setup_logging()
    log_run_header()
    if _TOKEN_REMOVED or _URL_REMOVED:
        logging.warning(f"Removed {_TOKEN_REMOVED} invisible/invalid character(s) from API_TOKEN and {_URL_REMOVED} from ABS_URL (copy & paste artefacts).")
    if not ABS_URL or not API_TOKEN or not LIBRARY_IDS:
        return fail_early(log_file, start_time, "ABS_URL, API_TOKEN or LIBRARY_IDS missing (web UI settings or environment).")
    try:
        logging.info("Checking API connection...")
        r = abs_session.get(f"{ABS_URL}/api/libraries")
        if r.status_code == 401:
            return fail_early(log_file, start_time, "ABS rejected the API token (HTTP 401). Create a new token in ABS and paste it again.")
        if r.status_code != 200:
            return fail_early(log_file, start_time, f"Cannot connect to ABS API (HTTP {r.status_code}). Check ABS_URL.")
        logging.info("ABS connection OK.")
    except Exception as e:
        return fail_early(log_file, start_time, f"Connection to ABS failed: {e}")

    reports['audible'] = {x['key']: x for x in rw_json(os.path.join(REPORT_DIR, "missing_audible.json"))}
    reports['goodreads'] = {x['key']: x for x in rw_json(os.path.join(REPORT_DIR, "missing_goodreads.json"))}
    reports['isbn'] = {x['key']: x for x in rw_json(os.path.join(REPORT_DIR, "missing_isbn.json"))}  # wrong ISBN, no verified replacement
    
    logging.info("--- Start ---")
    history, failed, recheck = rw_json(HISTORY_FILE), rw_json(FAILED_FILE), rw_json(RECHECK_FILE)
    GR_CACHE.update(rw_json(GR_CACHE_FILE))
    HC_CACHE.update(rw_json(HC_CACHE_FILE))
    SERIES_ALIASES.update(rw_json(SERIES_ALIASES_FILE))
    SERIES_INDEX.update(rw_json(SERIES_INDEX_FILE))
    AUD_GENRES.update((rw_json(AUD_GENRES_FILE) or {}).get('genres') or [])
    GENRE_DROPS.update(rw_json(GENRE_DROPS_FILE) or {})
    USER_DROPS.update(rw_json(USER_DROPS_FILE) or {})  # F128
    NEW_PENDING.update(rw_json(NEW_PENDING_FILE) or [])
    PENDING_MANUAL.update(k for k in (rw_json(PENDING_MANUAL_FILE) or []) if isinstance(k, str))  # F519
    GENRE_SERIES_DROPS.update(rw_json(GENRE_SERIES_DROPS_FILE) or {})
    GENRE_LADDERS.update(rw_json(GENRE_LADDERS_FILE) or {})
    if SERIES_ALIASES or SERIES_INDEX:
        logging.info(f"Series aliases: {sum(len(v) for v in SERIES_ALIASES.values())} | Known series: {sum(len(v) for v in SERIES_INDEX.values())}")
    RESULTS.update(rw_json(RESULTS_FILE)); OVERRIDES.update(rw_json(OVERRIDES_FILE))
    COVER_STATE.update(rw_json(COVER_STATE_FILE))
    COVER_RETRY.update(rw_json(COVER_RETRY_FILE) or {})
    ROLE_NAMES.update(rw_json(ROLE_NAMES_FILE) or [])
    HC_USAGE.update(rw_json(HC_USAGE_FILE) or {})
    SOURCE_STATE.update(rw_json(SOURCE_STATE_FILE) or {})
    LAST_WRITTEN.update(rw_json(LAST_WRITTEN_FILE) or {}); MANUAL_FIELDS.update(rw_json(MANUAL_FIELDS_FILE) or {})
    FILLED_NARR.update(rw_json(FILLED_NARR_FILE) or [])
    IDENTITY_DESC.update(rw_json(IDENTITY_DESC_FILE) or [])
    SHARED_DESC.update(rw_json(SHARED_DESC_FILE) or [])
    IDENTITY_META.update(rw_json(IDENTITY_META_FILE) or [])
    SUMMARY_INDEX.update(rw_json(SUMMARY_INDEX_FILE) or {})
    try:  # also every narrator fill already in the journal (runs before this file existed)
        with open(CHANGES_FILE, encoding='utf-8', errors='replace') as f_:  # F543 (round 78)
            for l in f_:
                if '"field": "narrators"' not in l or 'audible_meta' not in l: continue
                try: e_ = json.loads(l)  # F153: one broken line stopped the whole scan of the journal (and every line was parsed twice)
                except ValueError: continue
                if isinstance(e_, dict) and e_.get('source') == 'audible_meta' and e_.get('key'): FILLED_NARR.add(e_['key'])
    except OSError: pass
    logging.getLogger().addHandler(ITEM_LOG)
    if GR_BACKGROUND:  # the web UI's Goodreads background mode: no backup, no scan, no summary (last_run.env stays the last scan's)
        if not GOODREADS_ENABLED:
            logging.info("Goodreads is switched off (GOODREADS_ENABLED=false): background mode not started"); return
        try:
            try: backfill_release_dates()  # so the mode knows the new releases at once (no Goodreads request)
            except Exception as e: logging.warning(f"Release dates not looked up ({type(e).__name__}: {e})")
            goodreads_background()
        finally:
            if not DRY_RUN:
                # F225 (parallel review round 3): the hours-old copy of last_written.json is never written back (GR writes no watched field)
                rw_json(SOURCE_STATE_FILE, SOURCE_STATE); rw_json(GR_CACHE_FILE, GR_CACHE)
            rw_json(RESULTS_FILE, RESULTS)
        return
    if ABS_BACKUP and not DRY_RUN and not create_abs_backup():
        return fail_early(log_file, start_time, "ABS backup failed - nothing was written. Check ABS: Settings -> Backups (backup path, disk space) or set ABS_BACKUP=false to run without a backup.")
    if REWRITE_RATING_SYMBOLS:
        rewrite_symbols_pass()
        log_run_summary(start_time, {}); write_env_file(log_file, start_time); write_debug_bundle(log_file)
        return
    if REMOVE_RATINGS:
        remove_ratings_pass()
        log_run_summary(start_time, {}); write_env_file(log_file, start_time); write_debug_bundle(log_file)
        return
    if not SERIES_ONLY:
        global BREAKER
        BREAKER = SH.Breaker(SOURCE_STATE, SST.SOURCES)
        source_canaries()
        if 'audible' not in SOURCE_DOWN:
            try: backfill_release_dates()
            except Exception as e: logging.warning(f"Release dates not looked up ({type(e).__name__}: {e})")
        if 'audible' in SOURCE_DOWN: logging.error("🚨 Per-book part skipped: the Audible check failed (see above). The library task still runs.")
        run_libraries(history, failed, recheck)
        if net_guard.GAVE_UP: logging.error(f"🌐 Run stopped early - network outage: {', '.join(f'{h} ({w})' for h, (w, _t) in net_guard.GAVE_UP.items())}. Untouched books are done next run, no strikes.")
        try: group_confirm()
        except (RateLimitException, requests.RequestException) as e_:  # F507 (round 54): never lose the end-of-run saves over this check
            logging.warning(f"Group check skipped ({type(e_).__name__}: {e_})")
        if not DRY_RUN:
            rw_json(HISTORY_FILE, history); rw_json(FAILED_FILE, failed); rw_json(RECHECK_FILE, recheck); rw_json(NEW_PENDING_FILE, sorted(NEW_PENDING))
            save_pending_manual()  # F519
            save_source_caches(force=True)  # I4: the last books' source state / caches
        try: export_review()
        except Exception as e: logging.warning(f"review.json not written ({type(e).__name__}: {e})")
        save_reports()
        if AUTHOR_NOTES: rw_json(os.path.join(REPORT_DIR, "author_variants.json"), AUTHOR_NOTES)
        rw_json(RESULTS_FILE, RESULTS)  # also in DRY_RUN: it is the web UI's view of the last check
        if not DRY_RUN: rw_json(COVER_STATE_FILE, COVER_STATE); rw_json(COVER_RETRY_FILE, COVER_RETRY)
        rw_json(ROLE_NAMES_FILE, sorted(ROLE_NAMES))  # knowledge, also from dry runs
        rw_json(HC_USAGE_FILE, HC_USAGE)  # real requests count in dry runs too
        if not DRY_RUN: rw_json(LAST_WRITTEN_FILE, LAST_WRITTEN); rw_json(MANUAL_FIELDS_FILE, MANUAL_FIELDS)
        if not DRY_RUN and len(SIBLING_CACHE) > 1: rw_json(SIBLING_FILE, {k: v for k, v in SIBLING_CACHE.items() if k != '_'})
        if not DRY_RUN: rw_json(FILLED_NARR_FILE, sorted(FILLED_NARR))

    series_result = {}
    # F550 (review round 86): the embed runs after the series task because that task may still rename a series / author - when it was due
    # but failed or stopped early (library listing failed), its changes and review entries (F549) are missing: no embed in this run
    series_due_, series_done_ = (SERIES_MERGE or LIBRARY_REPORT) and (not ONLY_ITEMS or FOLLOW_UP_TASKS), False
    if series_due_:  # user 2026-11-15: 'only new' left merges + missing list undone
        lib_written = set()
        def lib_update(iid, key, *a, **kw):  # library-task writes are OUR writes: not a 'manual update' in the next run
            scan_gate()  # no write while an ABS scan runs (it would overwrite it)
            try: ok = abs_update(iid, key, *a, **kw)
            except requests.exceptions.RequestException as e:
                # code loop 2026-11-30 (F102): one timed-out write stopped the whole library task (genres, tags, numbers, review files after it)
                logging.warning(f"        ⚠️ ABS write for '{a[0] if a else key}' failed ({type(e).__name__}) - skipped, the next run tries again"); return False
            if ok and not DRY_RUN: lib_written.add(key)
            return ok
        try:
            import abs_series
            wait_for_abs_scan('the series & library task')
            series_result = abs_series.run({
                'session': abs_session, 'abs_url': ABS_URL, 'library_ids': LIBRARY_IDS, 'dry_run': DRY_RUN,
                'abs_update': lib_update, 'report_dir': REPORT_DIR, 'merge': SERIES_MERGE, 'report': LIBRARY_REPORT,
                'lock_after_merge': SERIES_LOCK_AFTER_MERGE, 'author_normalize': AUTHOR_NORMALIZE,
                'aliases': SERIES_ALIASES, 'aliases_file': SERIES_ALIASES_FILE, 'index_file': SERIES_INDEX_FILE,
                'decisions_file': os.path.join(SCRIPT_DIR, 'merge_decisions.json'), 'merges_file': os.path.join(SCRIPT_DIR, 'merges.json'),
                'review_file': os.path.join(SCRIPT_DIR, 'merge_review.json'), 'shared_desc_file': SHARED_DESC_FILE, 'summary_index': SUMMARY_INDEX,
                'author_links': {n: sorted(a) for n, a in AUTHOR_LINKS.items()},
                'remove_role_credits': REMOVE_ROLE_CREDITS, 'new_rules_library': NEW_RULES_LIBRARY, 'new_book_days': NEW_BOOK_DAYS, 'genre_cleanup': GENRE_CLEANUP, 'audible_genres': AUD_GENRES, 'genre_drops': GENRE_DROPS, 'genre_series_drops': GENRE_SERIES_DROPS, 'user_genre_drops': {k_: v_.get('genres') for k_, v_ in USER_DROPS.items() if isinstance(v_, dict) and v_.get('genres')}, 'user_tag_drops': {k_: v_.get('tags') for k_, v_ in USER_DROPS.items() if isinstance(v_, dict) and v_.get('tags')}, 'genre_ladders': GENRE_LADDERS, 'load_workers': int(os.getenv('ABS_PARALLEL', '6') or 3),
                'genre_hc': {**{k_: v_['gv'] for k_, v_ in HC_CACHE.items() if isinstance(v_, dict) and v_.get('gv')}, **GENRE_HC}, 'genre_max': GENRE_MAX, 'book_languages': list(BOOK_LANGUAGES), 'remove_empty_authors': REMOVE_EMPTY_AUTHORS, 'role_names': sorted(ROLE_NAMES), 'journal': journal_change,
                'audible_series_names': set(SERIES_ASINS),
                'new_book_days': NEW_BOOK_DAYS,
                'extra': {'author_notes': AUTHOR_NOTES, 'unmapped_genres': UNMAPPED_GENRES},
            })
            series_done_ = not (series_result or {}).get('skipped')
            stats['series_merged'] = series_result.get('merges', 0)
            if not DRY_RUN and AUD_GENRES: rw_json(AUD_GENRES_FILE, {'genres': sorted(AUD_GENRES)})
            if not DRY_RUN: rw_json(GENRE_DROPS_FILE, GENRE_DROPS); rw_json(GENRE_SERIES_DROPS_FILE, GENRE_SERIES_DROPS); rw_json(GENRE_LADDERS_FILE, GENRE_LADDERS)
            if lib_written:  # 2026-11-09: 188 genre writes made 193 'manual updates' (full lookups, 1800 Hardcover requests) next run
                stamp = datetime.now(timezone.utc).isoformat(timespec='seconds')
                keep_ = manual_unprocessed()  # F519: an unprocessed manual update keeps its old history time (still due as manual)
                for k_ in lib_written:
                    if k_ in history and k_ not in keep_: history[k_] = stamp
                rw_json(HISTORY_FILE, history); rw_json(LAST_WRITTEN_FILE, LAST_WRITTEN)  # watched like the per-book writes
        except ImportError:
            logging.error("abs_series.py not found next to abs_ratings.py - series task skipped.")
        except Exception as e:
            logging.exception(f"Series task failed: {e}"); TASK_FAILED.add('series task failed')
    if series_due_ and not series_done_:  # F550: not final - quick mode starts another run for the book (within 24 h)
        if embed_on(): logging.info("   🏷️ Metadata not embedded: the series & library task did not finish in this run (it may still change series / authors) - tried again at the next quick-mode poll")
    else:
        try: embed_new_books()  # user decision 2026-12-06: after the series task (it may still rename a series), before the fingerprints
        except Exception as e: logging.exception(f"Embedding the metadata failed: {e}")
    try: refresh_own_fingerprints()
    except Exception as e: logging.warning(f"Fingerprint refresh failed: {e}")
    if MISSING_SERIES and (not ONLY_ITEMS or FOLLOW_UP_TASKS) and USE_AUDIBLE_API and 'audible' not in SOURCE_DOWN:
        # the library task may have merged / renamed series in THIS run: the series of the listing loaded at the start are stale
        # (2026-11-15: 'Spice and Wolf' and 'Spice and Wolf (Light Novel)' both on the list right after their merge) -> reload
        # F339: also a single-book run (quick mode with follow-up tasks) - its listing holds only that book's library: the report (and the
        # calendar sync after it) lost the other library's series
        if series_result or ONLY_ITEMS: SERIES_BOOKS.clear()
        try: missing_in_series_task()
        except Exception as e: logging.exception(f"Missing-volumes report failed: {e}"); TASK_FAILED.add('missing-volumes report failed')
    if not ONLY_ITEMS:  # source traffic light for the web UI overview (user 2026-11-09)
        st_ = lambda s_, on: ({'status': 'off', 'why': SOURCE_DOWN[s_]} if s_ in SOURCE_DOWN else {'status': 'ok' if on else 'disabled'})
        sh_ = {'ts': datetime.now().strftime('%Y-%m-%d %H:%M'), 'audible': st_('audible', USE_AUDIBLE_API),
               'hardcover': dict(st_('hardcover', HARDCOVER_ENABLED), daily_left=HC_STATE.get('daily_left'),
                                 **({'status': 'off', 'why': HC_STATE['disabled']} if HARDCOVER_ENABLED and HC_STATE.get('disabled') and 'hardcover' not in SOURCE_DOWN else {})),
               'goodreads': {'status': 'blocked' if GR_STATE['blocked'] else ('ok' if GOODREADS_ENABLED else 'disabled')}}
        rw_json(os.path.join(SCRIPT_DIR, 'source_health.json'), sh_)
    write_env_file(log_file, start_time)
    log_run_summary(start_time, series_result)
    logging.info(f"Debug bundle (send this one for troubleshooting): {os.path.join(LOG_DIR, 'debug_latest.log')}")
    if SUMMARY_INDEX: rw_json(SUMMARY_INDEX_FILE, SUMMARY_INDEX)  # Audible summaries seen (description of another book)
    write_debug_bundle(log_file)

if __name__ == "__main__": main()
