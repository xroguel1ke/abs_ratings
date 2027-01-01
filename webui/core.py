"""
Core of the web UI: settings, run manager (starts abs_ratings.py as a subprocess), scheduler,
notifications (Apprise) and readers for the files the script writes into the data folder.
The script itself stays a normal command line program; the UI only passes environment variables.
"""
import glob, json, os, re, secrets, signal, subprocess, sys, threading, time, zipfile, zlib, io
from datetime import datetime, timedelta, timezone

import requests
from werkzeug.security import generate_password_hash, check_password_hash

APP_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))          # repo root: abs_ratings.py lives here
CONFIG_DIR = os.getenv('CONFIG_DIR', '/config')                                # data folder (history, logs, reports ...)
LOG_DIR = os.path.join(CONFIG_DIR, 'logs')
REPORT_DIR = os.path.join(CONFIG_DIR, 'reports')
SETTINGS_FILE = os.path.join(CONFIG_DIR, 'settings.json')
RUNS_FILE = os.path.join(CONFIG_DIR, 'webui_runs.json')
if APP_DIR not in sys.path: sys.path.insert(0, APP_DIR)
import embed_new as EN  # noqa: E402  (dependency-free helper of abs_ratings.py: the same embed checks in quick mode)
import new_books as NB  # noqa: E402  (F900: the self-check of new books, only read here)
import more_books as MB  # noqa: E402  (F3603: what is new, which books a running quick run has taken)
import rating_block as RB  # noqa: E402  (F1620: pure text)
import audio_year as AY  # noqa: E402  (F1990: only read here)

# ---------------------------------------------------------------- settings
# (key, label, type, default, help, group). 'secret' fields are never sent back to the browser.
FIELDS = [
    # (key, label, type, default, help, group) - English source text (German in webui/i18n_de.py); groups are cards, SECTIONS the left menu
    ('ABS_URL', 'Audiobookshelf URL', 'str', '', 'e.g. http://192.168.50.16:13378', 'Connection'),
    ('API_TOKEN', 'ABS API token', 'secret', '', 'ABS: Settings → Users → API token', 'Connection'),
    ('LIBRARY_IDS', 'Libraries', 'libraries', '', 'Which ABS libraries are processed', 'Connection'),
    ('EBOOK_LIBRARY_IDS', 'E-book libraries', 'libraries', '', 'Processed after every scan: ratings from Hardcover and Goodreads only (no Audible), book data from the matching audiobook, first-publication year', 'Connection'),
    ('MANGA_LIBRARY_IDS', 'Manga libraries', 'libraries', '', 'Volumes of manga series: title, number, year, publisher, description and cover from Wikipedia, Apple Books and AniList. Nothing else touches these libraries', 'Connection'),
    ('GRAPHIC_AUDIO_LIBRARY_IDS', 'Graphic Audio libraries', 'libraries', '', 'Dramatized audiobooks (GraphicAudio): book data from the publisher, Audible and your other libraries. Their own step after every scan; the rules and lists of the other libraries do not see them', 'Connection'),  # F1970
    ('ABS_TIMEOUT', 'ABS timeout (s)', 'int', 30, '', 'Connection'),

    ('DRY_RUN', 'Scheduled scans as test run only', 'bool', True, 'On = nothing is written to ABS, changes are only planned', 'Run'),
    ('BATCH_SIZE', 'Books per scan', 'int', 300, 'Picked at random from all due books of all libraries', 'Run'),
    ('REFRESH_DAYS', 'Refresh after (days)', 'int', 90, '0 = every book is due (one complete pass, also in maintenance mode)', 'Run'),
    ('NEW_RELEASE_REFRESH', 'Refresh new releases more often', 'bool', False, 'New releases gain many ratings at first: Audible, Hardcover and Goodreads are refreshed sooner (also after 5 misses)', 'Run'),
    ('NEW_RELEASE_DAYS', 'New release = released within (days)', 'int', 90, 'Release date from Audible', 'Run'),
    ('NEW_RELEASE_REFRESH_DAYS', 'Refresh new releases after (days)', 'int', 10, '', 'Run'),
    ('RUN_MODE', 'Run mode', 'choice:auto|buildup|maintain', 'auto', 'auto: every book once, then only new and changed books plus a few random ones', 'Run'),
    ('MAINTAIN_SAMPLE', 'Random books per maintenance scan', 'int', 30, 'Besides new and changed books', 'Run'),
    ('QUICK_MODE_MINUTES', 'Quick mode: look for new books every (minutes)', 'int', 0, 'Looks for new books every N minutes and processes them at once. 0 = off', 'Run'),
    ('EMBED_NEW_BOOKS', 'Quick mode: write metadata into the files of new books', 'bool', True, 'After the check ABS writes the metadata into the audio files (backup kept). Only books added < 24 h ago', 'Run'),
    ('ABS_BACKUP', 'ABS backup before real scans', 'bool', True, 'ABS backup before writing (at most once a day). If it fails, nothing is written', 'Run'),
    ('BRAKE', 'Mass-change brake', 'bool', True, 'Stops a rule that suddenly overwrites a field of very many older books (within 24 h: title, series, narrators, ASIN from 40 books, other fields from 100, more in big libraries). The rest waits for you on the review list. For big changes you want, untick it when you start that scan', 'Run'),  # F922
    ('SLEEP_TIMER', 'Extra pause between books (s)', 'float', 0, 'Every source has its own minimum interval, so 0 is safe and fastest', 'Run'),
    ('NO_RATINGS_RECHECK_DAYS', 'Re-check books without ratings (days)', 'int', 7, '', 'Run'),
    ('LOG_LEVEL', 'Log level', 'choice:INFO|DEBUG', 'INFO', 'DEBUG only for troubleshooting (much bigger logs)', 'Logs'),
    ('LOG_RETENTION_DAYS', 'Keep logs (days)', 'int', 30, 'Older logs and planning files are deleted', 'Logs'),

    ('AUDIBLE_MARKETPLACES', 'Audible stores', 'str', 'com,co.uk,ca,com.au,de,fr,it,es', 'An ASIN is searched in these stores', 'Audible'),
    ('USE_AUDIBLE_API', 'Use the Audible API', 'bool', True, 'Off = read web pages only (not recommended)', 'Audible'),
    ('AUDIBLE_API_INTERVAL', 'Interval Audible API (s)', 'float', 0.5, '', 'Audible'),
    ('AUDIBLE_WEB_INTERVAL', 'Interval Audible web page (s)', 'float', 3, '', 'Audible'),
    ('BOOK_LANGUAGES', 'Languages of your books', 'str', '', 'e.g. English, German. Editions in other languages are never used. Empty = all', 'Audible'),
    ('RUNTIME_TOLERANCE_PCT', 'Same-book runtime tolerance (%)', 'float', 15, 'Max. runtime difference for the ASIN to still count as this book. Lower = fewer matches', 'Audible'),
    ('RUNTIME_TOLERANCE_MIN', 'Same-book runtime tolerance (min)', 'float', 20, 'Both limits must be exceeded', 'Audible'),

    ('HARDCOVER_ENABLED', 'Use Hardcover', 'bool', True, 'The scan stops shortly before the daily limit', 'Hardcover'),
    ('HARDCOVER_TOKEN', 'Hardcover API token', 'secret', '', 'hardcover.app → Settings → API', 'Hardcover'),
    ('HARDCOVER_PAID', 'Paid Hardcover plan', 'bool', False, 'Free plan: 5,000 requests a day, paid: 50,000. Both 60 per minute', 'Hardcover'),
    ('HARDCOVER_INTERVAL', 'Interval Hardcover (s)', 'float', 1.1, 'Hardcover allows 60 requests per minute', 'Hardcover'),

    # Goodreads = its own background mode (user 2026-11-18), apart from the scans (Audible, Hardcover): see GoodreadsBackground
    ('GOODREADS_ENABLED', 'Goodreads background mode', 'bool', False, 'Pauses while a scan runs', 'Goodreads'),
    ('GR_MODE_MINUTES', 'Minutes between two books', 'float', 7, 'With a little jitter. Fewer minutes = faster, but Goodreads blocks sooner', 'Goodreads'),
    ('GR_MODE_DAILY', 'Books per day at most', 'int', 300, '', 'Goodreads'),
    ('GR_MODE_PAUSE_MIN', 'Pause after a block (minutes)', 'int', 15, 'Doubles with every block in a row, at most 24 hours', 'Goodreads'),
    ('GR_BOOK_PAGES', 'Goodreads book page first', 'bool', True, 'Off = read the rating from the search list only', 'Goodreads'),
    ('GR_IMPERSONATE', 'Goodreads: imitate a browser signature', 'bool', False, 'Looks like Chrome to Goodreads (no real browser). At your own risk', 'Goodreads'),
    ('GOODREADS_INTERVAL', 'Seconds between two requests of one book', 'float', 10, '', 'Goodreads'),

    ('RATING_ORDER', 'Sources in the rating block', 'order:audible|goodreads|hardcover', 'audible,goodreads,hardcover', 'Ticked sources are shown, top to bottom (all enabled sources are still asked)', 'Metadata'),
    ('RATING_ICONS', 'Rating symbols', 'choice:moons|stars|circles|squares|diamonds|yellow_stars|hearts|traffic|green_squares|orange_circles', 'moons', 'For new ratings; "Change all rating symbols" updates existing ones', 'Metadata'),
    ('RATING_LABELS', 'Rating block language', 'choice:en|de', 'en', '', 'Metadata'),
    ('RATING_POSITION', 'Rating block position', 'choice:top|bottom', 'top', 'For new and newly checked books; "Change now" moves the ratings of all existing ones', 'Metadata'),
    ('RATING_LINKS', 'Rating icons link to the book page', 'bool', True, 'Click 🏆 / 🎙️ / 📖 to open the book on Audible, Goodreads or Hardcover. Existing blocks follow on their next update', 'Metadata'),  # F637
    ('RATING_MIN_COUNT', 'Minimum number of ratings', 'int', 0, 'A source with fewer ratings is not shown (0 = all)', 'Metadata'),
    ('AUDIOBOOK_YEAR', 'Year of audiobooks', 'choice:book|audio', 'book', 'The year ABS shows for audiobooks. Both years are kept, so switching is quick; e-books always show the first publication. For new books; "Change now" changes all existing ones', 'Metadata'),  # F1990
    ('FILL_COVERS', 'Set missing covers', 'bool', True, 'When ABS has no cover: for every ASIN the match accepted (as for ratings)', 'Metadata'),
    ('MATCH_CHAPTERS', 'Take Audible chapters', 'bool', True, "Audible's chapters for files without real chapters, when the runtime fits (no chapters at all: up to 60 s off)", 'Metadata'),
    ('COVERS_TO_METADATA', 'Keep folder covers in ABS metadata', 'bool', True, 'A cover ABS took from the book folder is copied once into its metadata folder (cache), so apps no longer wake the disk. Same image, the folder file stays; also for locked covers', 'Metadata'),
    ('UPDATE_COVERS', 'Replace existing covers', 'bool', True, 'Only for a verified ASIN; the old cover is backed up', 'Metadata'),
    ('GENRE_LANGUAGE', 'Genre language', 'choice:en|keep', 'en', 'Audible.de genres are translated to English', 'Metadata'),
    ('GENRE_RULES', 'Genre rules', 'text', '', 'One per line: "Old => New" renames, "Old => -" blocks a genre', 'Metadata'),
    ('GENRE_MAX', 'Genres per book (max.)', 'int', 6, "Audible's genres stay first; genres only one book has go. 0 = no limit", 'Metadata'),

    ('SERIES_MERGE', 'Merge series automatically', 'bool', True, 'Only safe cases; uncertain ones go to the review list', 'Series & authors'),
    ('AUTHOR_NORMALIZE', 'Unify author spellings', 'bool', True, '', 'Series & authors'),
    ('REMOVE_ROLE_CREDITS', 'Keep only real authors', 'bool', True, 'Removes illustrators, translators etc. from the author field if a real author remains', 'Series & authors'),
    ('AUTHOR_META', 'Photos and biographies of the authors', 'bool', True, 'Filled automatically for new authors and those without one, in the manga and Graphic Audio libraries too, only for people your books prove (Audible, Hardcover, Wikipedia, the e-book itself). Yours are never replaced', 'Series & authors'),  # F1670
    ('MISSING_SERIES', 'List missing volumes of your series', 'bool', True, 'Compares your series with Audible after every scan', 'Series & authors'),
    ('SERIES_LIST_DAYS', 'Missing volumes: refresh Audible series lists after (days)', 'int', 1, 'New volumes on Audible show up at the latest after this time (1 = daily)', 'Series & authors'),
    ('MISSING_NOVELLAS', 'Missing volumes: include novellas (0.5, 2.5 ...)', 'bool', False, '', 'Series & authors'),
    ('EBOOK_SERIES_AUDIO', 'Missing volumes: also series held only as e-books', 'bool', False, 'Their audiobooks count as missing (all volumes Audible has in the e-books\' language). Needs e-book libraries', 'Series & authors'),
    ('GENRE_CLEANUP', 'Clean up genres', 'bool', True, 'One spelling per genre; drops number-only and foreign-script genres', 'Series & authors'),
    ('REMOVE_EMPTY_AUTHORS', 'Remove empty authors', 'bool', True, 'Deletes ABS authors without books (left over after merges)', 'Series & authors'),
    ('LIBRARY_REPORT', 'Create the library report', 'bool', True, '', 'Series & authors'),
    ('SERIES_LOCK_AFTER_MERGE', 'Set lock_series after a merge', 'bool', False, 'Old variant, not recommended', 'Series & authors'),

    ('UI_LANGUAGE', 'Language', 'choice:en|de', 'en', '', 'Interface'),

    ('GCAL_ENABLED', 'Release calendar in Google Calendar', 'bool', False, 'Announced volumes of your series with a release date become all-day events. Synced after every scan', 'Calendar'),
    ('GCAL_CALENDAR_ID', 'Calendar ID', 'str', '', 'Google Calendar → settings of the calendar → Integrate calendar → Calendar ID', 'Calendar'),
    ('GCAL_KEY', 'Service account key (JSON)', 'secret', '', 'Paste the content of the downloaded key file. Only this one calendar is shared with it', 'Calendar'),
]
CHOICE_LABELS = {'en': 'English', 'de': 'Deutsch', 'moons': '🌕🌕🌕🌗🌑', 'stars': '★★★⯪☆', 'circles': '●●●◐○', 'squares': '■■■◧□', 'diamonds': '◆◆◆⬖◇',
                 'yellow_stars': '⭐⭐⭐✨', 'hearts': '❤️❤️❤️💗🤍', 'traffic': '🟢🟢🟢🟡⚪', 'green_squares': '🟩🟩🟩🟨⬜', 'orange_circles': '🟠🟠🟠🟡⚪', 'top': 'Above the description', 'bottom': 'Below the description', 'book': 'First publication of the book', 'audio': 'Release of the audiobook',
                 'keep': 'Keep as delivered', 'auto': 'Automatic', 'buildup': 'Build-up (whole library)', 'maintain': 'Maintenance (new and changed books)',
                 'INFO': 'Normal', 'DEBUG': 'Debug (detailed)'}
# rarely changed: shown folded ("Advanced") inside their card
ADVANCED = {'ABS_TIMEOUT', 'BRAKE', 'SLEEP_TIMER', 'NO_RATINGS_RECHECK_DAYS', 'USE_AUDIBLE_API', 'AUDIBLE_API_INTERVAL',
            'AUDIBLE_WEB_INTERVAL', 'RUNTIME_TOLERANCE_PCT', 'RUNTIME_TOLERANCE_MIN', 'HARDCOVER_INTERVAL', 'GOODREADS_INTERVAL', 'GR_BOOK_PAGES',
            'GR_IMPERSONATE', 'GR_MODE_PAUSE_MIN', 'SERIES_LOCK_AFTER_MERGE',
            # user 2026-11-24 ('expert settings hinter einem schalter wie sonarr'): set once or fine tuning
            'RUN_MODE', 'MAINTAIN_SAMPLE', 'NEW_RELEASE_DAYS', 'NEW_RELEASE_REFRESH_DAYS', 'AUDIBLE_MARKETPLACES', 'HARDCOVER_PAID',
            'GR_MODE_MINUTES', 'GR_MODE_DAILY', 'RATING_MIN_COUNT', 'COVERS_TO_METADATA', 'GENRE_LANGUAGE', 'GENRE_RULES',
            'SERIES_LIST_DAYS', 'MISSING_NOVELLAS', 'GENRE_CLEANUP', 'REMOVE_EMPTY_AUTHORS', 'LIBRARY_REPORT', 'LOG_LEVEL', 'LOG_RETENTION_DAYS'}
# settings sections (left menu, one form + save button each) -> the field groups (cards) they contain
# user 2026-11-24 ('alles dort ist sehr unübersichtlich'): 6 sections instead of 10. 'Schedule' and 'Notifications' are cards without FIELDS.
SECTIONS = {'Connection': ['Connection'], 'Scans': ['Run', 'Schedule'], 'Sources': ['Audible', 'Hardcover', 'Goodreads'],
            'Metadata': ['Metadata', 'Series & authors'], 'Notifications': ['Notifications', 'Calendar'], 'System': ['Logs', 'Interface']}
# older forms / links: the section name they posted -> its cards
SECTION_ALIASES = {'Run': ['Run'], 'Schedule': ['Schedule'], 'Series & authors': ['Series & authors'], 'Calendar': ['Calendar'],
                   'Logs': ['Logs'], 'Interface': ['Interface']}
# a sub-heading before this field inside its card
SUBHEADS = {'DRY_RUN': 'Scope', 'REFRESH_DAYS': 'Refresh', 'RUN_MODE': 'Selection', 'QUICK_MODE_MINUTES': 'Extras',
            'RATING_ORDER': 'Rating block', 'AUDIOBOOK_YEAR': 'Year', 'FILL_COVERS': 'Covers and chapters', 'GENRE_LANGUAGE': 'Genres'}
# shown only while this switch is on
DEPENDS = {'NEW_RELEASE_DAYS': 'NEW_RELEASE_REFRESH', 'NEW_RELEASE_REFRESH_DAYS': 'NEW_RELEASE_REFRESH',
           'HARDCOVER_TOKEN': 'HARDCOVER_ENABLED', 'HARDCOVER_PAID': 'HARDCOVER_ENABLED',
           'GR_MODE_MINUTES': 'GOODREADS_ENABLED', 'GR_MODE_DAILY': 'GOODREADS_ENABLED',
           'SERIES_LIST_DAYS': 'MISSING_SERIES', 'MISSING_NOVELLAS': 'MISSING_SERIES', 'EBOOK_SERIES_AUDIO': 'MISSING_SERIES',
           'GCAL_CALENDAR_ID': 'GCAL_ENABLED', 'GCAL_KEY': 'GCAL_ENABLED'}
def section_slug(name): return re.sub(r'[^a-z0-9]+', '-', name.lower().replace('&', 'and')).strip('-')
# cards that belong to a data source: colour dot
PROVIDERS = {'Audible': ('', '#c8833a', 'Main source: ASIN, ratings, metadata, cover'),
             'Hardcover': ('', '#6f7f5a', 'Ratings and print ISBN'),
             'Goodreads': ('', '#8a6f52', 'Ratings in their own background mode: one book every few minutes, apart from the scans')}
SCRIPT_KEYS = [f[0] for f in FIELDS if f[0] not in ('LOG_RETENTION_DAYS', 'UI_LANGUAGE') and not f[0].startswith('GCAL_')]  # the calendar is the web UI's job
DEFAULTS = {f[0]: f[3] for f in FIELDS}
DEFAULTS.update({
    'schedule_enabled': False, 'schedule_mode': 'simple', 'schedule_days': [0, 1, 2, 3, 4, 5, 6],
    'schedule_time': '02:30', 'schedule_cron': '30 2 * * *',
    'apprise_url': '', 'notify_on': 'errors',
    'password_hash': generate_password_hash('admin'), 'must_change_password': True,
    'secret_key': '',
})

_lock = threading.RLock()


_SESSION_SECRET = secrets.token_hex(32)  # F133: used while settings.json cannot be read (never written in that case)


def load_settings():
    with _lock:
        broken = False
        try:
            with open(SETTINGS_FILE, encoding='utf-8') as f: data = json.load(f)
            if not isinstance(data, dict): raise ValueError('settings.json is no JSON object')
        except FileNotFoundError: data = {}
        except (OSError, ValueError) as e:
            # code loop 2026-12-01 (F133): an unreadable / broken settings.json was replaced by the DEFAULTS at once (the missing secret key
            # triggered a save) - ABS address, token, schedules gone. Now: a copy is kept once, nothing is written, defaults only in memory
            broken, data = True, {}
            try:
                bk = f"{SETTINGS_FILE}.broken-{datetime.now():%Y%m%d}"
                if os.path.exists(SETTINGS_FILE) and not os.path.exists(bk):
                    import shutil; shutil.copy2(SETTINGS_FILE, bk)
                    import logging; logging.getLogger("webui").error(f"settings.json not readable ({e}) - copy kept as {os.path.basename(bk)}, nothing overwritten")
            except OSError: pass
        s = dict(DEFAULTS); s.update(data)
        if not s.get('secret_key'):
            if broken: s['secret_key'] = _SESSION_SECRET
            else: s['secret_key'] = secrets.token_hex(32); save_settings(s)
        return s


def _settings_unreadable():
    try:
        with open(SETTINGS_FILE, encoding='utf-8') as f: return not isinstance(json.load(f), dict)
    except FileNotFoundError: return False
    except (OSError, ValueError): return True


def save_settings(s, force=False):
    """force: a save you started (settings page, import, password). Background saves (scan form, weekly summary) never replace a settings.json
    that cannot be read (F133: it would be overwritten with the defaults)."""
    with _lock:
        if not force and _settings_unreadable():
            import logging; logging.getLogger('webui').error('settings.json not readable - background save skipped (nothing overwritten)'); return
        os.makedirs(CONFIG_DIR, exist_ok=True)
        tmp = SETTINGS_FILE + '.tmp'
        with open(tmp, 'w', encoding='utf-8') as f: json.dump(s, f, indent=2, ensure_ascii=False)
        os.replace(tmp, SETTINGS_FILE)


SCAN_FORM_BOOL = ('task_meta', 'task_authors', 'task_series', 'task_chapters', 'dry', 'backup', 'HARDCOVER_ENABLED')
SCAN_FORM_INT = ('BATCH_SIZE', 'REFRESH_DAYS')


def scan_form(s):
    """Last choices on the scan page; defaults from the saved settings (a choice there never changes a setting)."""
    f = {'task_meta': True, 'task_authors': bool(s.get('AUTHOR_NORMALIZE') or s.get('REMOVE_ROLE_CREDITS') or s.get('REMOVE_EMPTY_AUTHORS')),
         'task_series': bool(s.get('SERIES_MERGE')), 'task_chapters': False, 'dry': True, 'backup': bool(s.get('ABS_BACKUP')),
         'BATCH_SIZE': s.get('BATCH_SIZE'), 'REFRESH_DAYS': s.get('REFRESH_DAYS'), 'HARDCOVER_ENABLED': bool(s.get('HARDCOVER_ENABLED')),
         'selection': 'all', 'list': '', 'adv_open': False}
    f.update({k: v for k, v in (s.get('scan_form') or {}).items() if k in f})
    return f


def save_scan_form(form):
    """form: request.form of the scan page (checkbox missing = off)."""
    s = load_settings()
    f = {k: form.get(k) == 'on' for k in SCAN_FORM_BOOL}
    for k in SCAN_FORM_INT:
        try: f[k] = max(NUM_MIN.get(k, 0), int(form.get(k)))  # F349
        except (TypeError, ValueError): f[k] = s.get(k)
    f['selection'] = form.get('selection') if form.get('selection') in ('all', 'problems', 'new', 'list') else 'all'
    f['list'] = (form.get('list') or '')[:20000]
    f['adv_open'] = form.get('adv_open') == '1'
    s['scan_form'] = f
    save_settings(s)
    return f


APP_VERSION = os.getenv('APP_VERSION', 'dev')
_UPDATE = {'ts': 0, 'newer': False}


def update_available():
    """'branch@sha' image: is there a newer commit on that branch? Asked at most every 6 h (GitHub API, no token, nothing sent)."""
    if '@' not in APP_VERSION: return False
    if time.time() - _UPDATE['ts'] < 6 * 3600: return _UPDATE['newer']
    _UPDATE['ts'] = time.time()
    branch, sha = APP_VERSION.split('@', 1)
    try:
        r = requests.get(f"https://api.github.com/repos/xroguel1ke/abs_ratings/commits/{branch}", timeout=10,
                         headers={'Accept': 'application/vnd.github+json', 'User-Agent': 'abs-ratings'})
        if r.status_code == 200: _UPDATE['newer'] = not str(r.json().get('sha', '')).startswith(sha[:7])
    except (requests.RequestException, ValueError): pass
    return _UPDATE['newer']


EXPORT_SKIP = {'password_hash', 'secret_key', 'must_change_password', 'apprise_url'} | {f[0] for f in FIELDS if f[2] == 'secret'}


def settings_export():
    return {k: v for k, v in load_settings().items() if k not in EXPORT_SKIP}


def settings_import(data):
    """Known keys only; tokens, password and notification URL are never imported. Returns the number of values taken."""
    known = {f[0] for f in FIELDS} | {'schedule_enabled', 'schedule_mode', 'schedule_days', 'schedule_time', 'schedule_cron', 'notify_on', 'scan_form', 'notify_events'}  # F222
    types = {f[0]: f[2] for f in FIELDS}
    s = load_settings(); n = 0
    for k, v in (data or {}).items() if isinstance(data, dict) else ():
        if k not in known or k in EXPORT_SKIP: continue
        t = types.get(k, '')
        # code loop 2026-11-30 (F106): values were taken unchecked - 'abc' in a number field made every run fail at its start
        # (int(os.getenv(...))); now the form's rules: numbers / yes-no converted, a choice only from its list, anything else skipped
        try:
            if t in ('bool', 'int', 'float'): v = coerce(t, v) if not isinstance(v, (list, dict)) else None
            elif t.startswith('choice:') and v not in t[7:].split('|'): v = None
            elif t in ('str', 'text', 'libraries') and not isinstance(v, str): v = None
        except (TypeError, ValueError): v = None
        if v is None and t: continue
        if t in ('int', 'float') and not num_ok(k, v): continue  # F326
        if k == 'schedule_time' and not (isinstance(v, str) and re.fullmatch(r'([01]?\d|2[0-3]):[0-5]\d', v)): continue
        if k == 'schedule_days' and not (isinstance(v, list) and all(isinstance(d, int) and 0 <= d <= 6 for d in v)): continue
        if k in ('schedule_enabled',) and not isinstance(v, bool): continue
        if k == 'notify_events' and not (isinstance(v, list) and all(x in NOTIFY_EVENTS for x in v)): continue  # F222
        s[k] = v; n += 1
    # F108: the form refuses a cron expression that never fires (it silently stopped every scheduled scan, 2026-11-15) - the import too
    if s.get('schedule_enabled') and s.get('schedule_mode') == 'cron' and not next_run_time(s):
        old_ = load_settings()
        for k in ('schedule_cron', 'schedule_mode', 'schedule_enabled'): s[k] = old_.get(k, s.get(k)) if k != 'schedule_enabled' else old_.get(k, False)
    save_settings(s, force=True)
    return n


def lock_report():
    """Lock tags per book (from the last check): {tag: [(key, title)]} - the locks are respected everywhere, this only shows them."""
    out = {}
    for k, r in results().items():
        for t in r.get('locks') or []: out.setdefault(t, []).append((k, r.get('title')))
    return dict(sorted(out.items()))


def same_asin_groups(s=None):
    """Books that share ONE ASIN (last results), checked against ABS (user question 2026-11-09: 'do I have these twice?'): books that
    are gone from ABS are left out, every book gets its folder, runtime and size, and the group a verdict:
    'same_folder' (ABS lists one folder twice), 'copy' (two folders, same runtime: the audiobook is stored twice),
    'editions' (runtimes differ: two recordings share one ASIN, one ASIN is wrong). Show only."""
    by = {}
    for k, r in results().items():
        if r.get('asin') and r.get('status') != 'ignored': by.setdefault(r['asin'], []).append({'key': k, 'title': r.get('title'), 'author': r.get('author')})
    out = []
    for a, v in by.items():
        if len(v) < 2: continue
        if s is not None:
            for b in v:
                try:
                    resp = abs_get(s, f"/api/items/{b['key'].split('_', 1)[1]}?expanded=1", timeout=10)
                    if resp.status_code == 404: b['gone'] = True; continue
                    it = resp.json(); m = it.get('media') or {}
                    b.update(path=it.get('relPath') or it.get('path') or '', minutes=round((m.get('duration') or 0) / 60), size_mb=round((it.get('size') or m.get('size') or 0) / 1e6))
                except Exception: pass
            v = [b for b in v if not b.get('gone')]
            if len(v) < 2: continue
        paths, mins = {b.get('path') for b in v if b.get('path')}, [b['minutes'] for b in v if b.get('minutes')]
        verdict = None
        if len(paths) == 1 and len(mins) == len(v): verdict = 'same_folder'
        elif mins and len(mins) == len(v): verdict = 'copy' if max(mins) - min(mins) <= 2 else 'editions'
        out.append([a, v, verdict])
    return sorted(out, key=lambda x: x[1][0]['title'] or '')


OTHER_HIDDEN_FILE = os.path.join(CONFIG_DIR, 'other_hidden.json')


def other_group_id(kind, *g):
    """Stable id of a group in 'Other': the ASIN + its books, or the titles + runtime of a duplicate pair."""
    if kind == 'asin':
        a, books = g
        return 'asin|' + str(a) + '|' + '+'.join(sorted(str(b.get('key')) for b in books))
    d = g[0]
    return 'dup|' + '|'.join(sorted(str(t) for t in d.get('titles') or [])) + '|' + str(d.get('seconds'))


def other_hidden(): return _load_json(OTHER_HIDDEN_FILE, {})


def set_other_hidden(gid, label='', hide=True):
    with _lock:
        d = other_hidden()
        if hide: d[gid] = {'label': label[:300], 'ts': datetime.now().isoformat(timespec='seconds')}
        else: d.pop(gid, None)
        _save_json(OTHER_HIDDEN_FILE, d)


def isbn_valid(v):
    """ISBN-10 / ISBN-13 checksum (an ASIN is never an ISBN)."""
    v = re.sub(r'[\s-]', '', str(v or '')).upper()
    if re.fullmatch(r'\d{13}', v): return sum(int(c) * (3 if i % 2 else 1) for i, c in enumerate(v)) % 10 == 0
    if re.fullmatch(r'\d{9}[\dX]', v): return sum((10 - i) * (10 if c == 'X' else int(c)) for i, c in enumerate(v)) % 11 == 0
    return False


def manual_fields():
    """Fields the user changed in ABS after our last write (change monitoring): never overwritten again. Newest first."""
    d = _load_json(os.path.join(CONFIG_DIR, 'manual_fields.json'), {})
    out = [{'key': k, 'field': f, **v} for k, fs in d.items() for f, v in (fs or {}).items()]
    return sorted(out, key=lambda x: x.get('ts') or '', reverse=True)


def check_password(s, pw): return check_password_hash(s['password_hash'], pw or '')


def set_password(s, pw):
    s['password_hash'] = generate_password_hash(pw); s['must_change_password'] = False; save_settings(s, force=True)


NUM_MIN = {'BATCH_SIZE': 1, 'ABS_TIMEOUT': 1, 'GR_MODE_MINUTES': 1, 'GR_MODE_DAILY': 1}  # F326: every other number >= 0

def num_ok(key, v):
    """F326 (parallel review round 7): BATCH_SIZE=-300 sliced away the last 300 books (a scan of nearly the whole library), ABS_TIMEOUT=0
    broke every ABS request."""
    return not isinstance(v, (int, float)) or isinstance(v, bool) or v >= NUM_MIN.get(key, 0)

def coerce(ftype, value):
    if ftype == 'bool': return value is True or str(value).strip().lower() in ('true', 'on', '1', 'yes')  # F348: 'True' / 'YES' from an imported file
    if ftype == 'int': return int(float(value or 0))
    if ftype == 'float': return float(value or 0)
    return (value or '').strip() if isinstance(value, str) else value


def script_env(s, extra=None):
    env = dict(os.environ)
    for k in SCRIPT_KEYS:
        v = s.get(k, DEFAULTS.get(k))
        env[k] = ('true' if v else 'false') if isinstance(v, bool) else str(v)
    env['DATA_DIR'] = CONFIG_DIR
    # Goodreads is asked ONLY by the background mode (GoodreadsBackground); every other script start leaves it out
    env['GOODREADS_ENABLED'] = 'true' if (extra or {}).get('GR_BACKGROUND') == '1' and s.get('GOODREADS_ENABLED') else 'false'
    env['PYTHONUNBUFFERED'] = '1'
    env.update({k: str(v) for k, v in (extra or {}).items()})
    return env


# ---------------------------------------------------------------- ABS helpers
def abs_get(s, path, timeout=10):
    return requests.get(f"{s['ABS_URL'].rstrip('/')}{path}", headers={'Authorization': f"Bearer {s['API_TOKEN']}"}, timeout=timeout)


COVER_DIR = os.path.join(CONFIG_DIR, 'cache', 'covers')


_SERIES_CACHE = {'ts': 0, 'data': None}
MISSING_HIDDEN_FILE = os.path.join(CONFIG_DIR, 'missing_hidden.json')


def missing_hidden(): return _load_json(MISSING_HIDDEN_FILE, {'series': [], 'volumes': []})


def set_missing_hidden(kind, ident, hide=True):
    h = missing_hidden(); lst = set(h.get(kind) or [])
    (lst.add if hide else lst.discard)(ident); h[kind] = sorted(lst); _save_json(MISSING_HIDDEN_FILE, h)
    _SERIES_CACHE['data'] = None


def library_series(force=False):
    """All series of the configured libraries with their books (ABS series endpoint, cached 5 min) plus the missing-volume state:
    [{'name', 'lib', 'author', 'books': [{'id','key','title','num','lang'}], 'langs', 'dups', 'missing_rel', 'missing_up', 'known'}]."""
    import time
    if not force and _SERIES_CACHE['data'] is not None and time.time() - _SERIES_CACHE['ts'] < 300: return _SERIES_CACHE['data']
    s = load_settings()
    rep = _load_json(os.path.join(REPORT_DIR, 'missing_in_series.json'), {})
    hid = missing_hidden(); hid_s, hid_v = set(hid.get('series') or []), set(hid.get('volumes') or [])
    # hidden volumes / series stay in the data (flag 'hidden'): the series page can show them again; counts leave them out
    miss = {(m.get('lib'), m.get('series')): dict(m, missing=[dict(x, hidden=x.get('asin') in hid_v) for x in m.get('missing') or []])
            for m in rep.get('series') or []}
    for g in rep.get('own_gaps') or []:  # F3415: gaps in the library's own numbers; without an ASIN the row and number name the volume
        e = miss.setdefault((g.get('lib'), g.get('series')), {k: v for k, v in g.items() if k != 'missing'}); e['missing'] = [*(e.get('missing') or []), *(dict(x, title=(f"{x['title']} ({x['author']})" if x.get('author') else x.get('title')) or f"{g.get('series')} #{x.get('num')}", vid=(v_ := x.get('asin') or f"{g.get('lib')}|{g.get('series')}|{x.get('num')}"), hidden=v_ in hid_v) for x in g.get('missing') or [])]
    known = set(rep.get('checked') or []); other = {(x.get('lib'), x.get('series')): x for x in rep.get('unchecked') or [] if isinstance(x, dict)}  # F2770
    out = []
    for lib in [x.strip() for x in str(s.get('LIBRARY_IDS') or '').replace(';', ',').split(',') if x.strip()]:  # F347
        try: res = abs_get(s, f'/api/libraries/{lib}/series?limit=5000&minified=1', timeout=60).json().get('results') or []
        except Exception: continue
        for se in res:
            name = se.get('name') or ''
            books = []
            for b in se.get('books') or []:
                md = (b.get('media') or {}).get('metadata') or {}
                m_ = re.search(r'(?:^|, )' + re.escape(name) + r' #(\S+?)(?:,|$)', md.get('seriesName') or '')  # F235: not 'Great Saga #3' for 'Saga'
                books.append({'id': b.get('id'), 'key': f"{lib}_{b.get('id')}", 'title': md.get('title') or '?', 'num': m_.group(1) if m_ else '',
                              'lang': md.get('language') or '', 'author': (md.get('authorName') or '').split(',')[0].strip()})
            def sk(b):
                try: return (0, float(b['num']))
                except ValueError: return (1, 0)
            books.sort(key=sk)
            nums = {}
            for b in books:
                if b['num']: nums.setdefault((b['num'], b['lang']), set()).add(b['title'].lower())
            mm = miss.get((lib, name)) or {}
            sid = f"{lib}|{name}"
            s_hidden = sid in hid_s
            vis = [x for x in mm.get('missing') or [] if not x['hidden'] and not s_hidden]
            out.append({'sid': sid, 'hidden': s_hidden, 'missing_new': sum(1 for x in vis if x.get('new')),
                        'missing_hidden': sum(1 for x in mm.get('missing') or [] if x['hidden']) + (len(mm.get('missing') or []) if s_hidden else 0),'name': name, 'lib': lib, 'author': books[0]['author'] if books else '', 'books': books,
                        'langs': sorted({b['lang'] for b in books if b['lang']}), 'mixed': len({b['lang'] for b in books if b['lang']}) > 1, 'dups': sorted(n for (n, _l), t in nums.items() if len(t) > 1),
                        'missing_rel': sum(1 for x in vis if not x.get('upcoming')),
                        'missing_up': sum(1 for x in vis if x.get('upcoming')), 'known': (name in known and (lib, name) not in other) or bool(mm), 'why': (other.get((lib, name)) or {}).get('why'), 'other_list': (o_.get('list_author') or '') if (o_ := other.get((lib, name))) and o_.get('why', 'other_author') == 'other_author' else None,
                        'store': mm.get('store') or 'www.audible.com',
                        # books and missing volumes in one list, in number order: the series page shows the gaps where they are
                        'entries': sorted([dict(b, kind='book') for b in books] + [dict(x, kind='missing') for x in mm.get('missing') or [] if x.get('asin') or x.get('title')],
                                          key=lambda e: sk({'num': str(e.get('num') or '')}))})
    out.sort(key=lambda x: x['name'].lower())
    _SERIES_CACHE.update(ts=time.time(), data=out, generated=rep.get('generated'))
    return out


LANG_NAMES = {'english': 'English', 'german': 'German', 'french': 'French', 'spanish': 'Spanish', 'italian': 'Italian', 'japanese': 'Japanese'}
DETAIL_FIELDS = ['title', 'subtitle', 'authors', 'narrators', 'series', 'language', 'publisher', 'publishedYear', 'genres', 'isbn', 'asin', 'description']


RE_RATING_BLOCK_W = RB.RE_BLOCK  # = abs_ratings.RE_RATING_BLOCK


def keep_rating_block(old, new_text):
    """F245: Audible's text with the book's rating block where it was (top / bottom)."""
    c = RB.cut(old)
    return RB.join(new_text, c[1], RB.side(old) or load_settings().get('RATING_POSITION')) if c else new_text  # F1624: by the text beside it, not by the middle (a short text under 5 rating lines)


def book_detail(key, domain=None):
    """Book page: every ABS field next to Audible's value for the ASIN (Audible answer cached 1 day). -> (rows, tags, item) or (None, ...)."""
    import time
    s = load_settings(); iid = key.split('_', 1)[-1]
    from abs_series import strip_series_format as _ssf
    if not s.get('ABS_URL') or not s.get('API_TOKEN'): return None, [], {}
    try: it = abs_get(s, f'/api/items/{iid}?expanded=1', timeout=15).json()
    except Exception: return None, [], {}
    if not isinstance(it, dict) or not it.get('media'): return None, [], {}
    md = (it.get('media') or {}).get('metadata') or {}
    tags = sorted(t for t in (it.get('media') or {}).get('tags') or [] if t.startswith('lock_'))
    aud = {}
    if md.get('asin'):
        cache = os.path.join(CONFIG_DIR, 'cache', f"aud_{md['asin']}.json")
        if os.path.exists(cache) and time.time() - os.path.getmtime(cache) < 86400: aud = _load_json(cache, {})
        else:
            for dom in ([domain] if domain else []) + ['www.audible.com', 'www.audible.de', 'www.audible.co.uk']:
                try:
                    r = requests.get(f"https://{dom.replace('www.', 'api.')}/1.0/catalog/products/{md['asin']}",
                                     params={'response_groups': 'product_desc,product_attrs,contributors,series,category_ladders,product_extended_attrs'},
                                     headers={'User-Agent': 'Mozilla/5.0', 'Accept': 'application/json'}, timeout=15)
                    p = r.json().get('product') if r.status_code == 200 else None
                except Exception: p = None
                if p and p.get('title'):
                    aud = {'title': p.get('title'), 'subtitle': p.get('subtitle'),
                           'authors': [a['name'] for a in p.get('authors') or [] if not re.search(r' - (translator|illustrator|editor|introduction|foreword|afterword|Übersetzer)', a.get('name') or '', re.I)],
                           'narrators': [n['name'] for n in p.get('narrators') or []],
                           # code loop 2026-12-01 (F149): the scan's series name rules (format label, F127 marketing tail) - 'Take Audible' wrote them back
                           'series': [{'name': _ssf(x.get('title')), 'sequence': x.get('sequence') or None} for x in p.get('series') or [] if x.get('title')],
                           'language': LANG_NAMES.get(str(p.get('language') or '').lower(), p.get('language')), 'publisher': p.get('publisher_name'),
                           'publishedYear': (p.get('release_date') or '')[:4] or None, 'asin': md['asin'], 'description': p.get('publisher_summary'), 'store': dom}
                    try: os.makedirs(os.path.dirname(cache), exist_ok=True); _save_json(cache, aud)
                    except (OSError, RuntimeError): pass  # F157: the 1-day cache is a nicety - never the book page's error
                    break
    cur = {'title': md.get('title'), 'subtitle': md.get('subtitle'), 'authors': [a.get('name') for a in md.get('authors') or []], 'narrators': md.get('narrators') or [],
           'series': [{'name': x.get('name'), 'sequence': x.get('sequence')} for x in md.get('series') or []], 'language': md.get('language'), 'publisher': md.get('publisher'),
           'publishedYear': md.get('publishedYear'), 'genres': md.get('genres') or [], 'isbn': md.get('isbn'), 'asin': md.get('asin'), 'description': md.get('description')}
    norm = lambda v: json.dumps(v, sort_keys=True, ensure_ascii=False).lower() if v not in (None, '', []) else ''
    rows = []
    for f in DETAIL_FIELDS:
        a = aud.get(f) if f in aud else None
        lock = 'lock_subtitle' if f == 'subtitle' else ('lock_year' if f == 'publishedYear' else f'lock_{f}')  # F242: own lock (lock_title still covers it)
        same_ = norm(RE_RATING_BLOCK_W.sub('', cur.get(f) or '').strip()) == norm((a or '').strip()) if f == 'description' else norm(cur.get(f)) == norm(a)  # F245
        rows.append({'field': f, 'abs': cur.get(f), 'aud': a, 'same': same_ or a in (None, '', []),
                     'can_apply': f in aud and a not in (None, '', []) and f not in ('asin',), 'lock': lock, 'locked': lock in tags or (f == 'subtitle' and 'lock_title' in tags) or 'lock_all' in tags or 'lock_metadata' in tags})  # F288
    return rows, tags, it


def other_kind(key):
    """F3012: 'e' = a book of an e-book library, 'g' = of a Graphic Audio library, '' = neither (an audiobook, manga, unknown)."""
    s = load_settings(); lib = str(key).partition('_')[0]; has = lambda f: lib in [x.strip() for x in str(s.get(f) or '').replace(';', ',').split(',') if x.strip()]
    return '' if not lib or has('LIBRARY_IDS') else 'e' if has('EBOOK_LIBRARY_IDS') else 'g' if has('GRAPHIC_AUDIO_LIBRARY_IDS') else ''


def _other_row(it):
    m = (it.get('media') or {}).get('metadata') or {}; many = lambda f, one: ', '.join(str(x.get('name')) + (f" #{x['sequence']}" if x.get('sequence') else '') for x in m.get(f) or [] if isinstance(x, dict) and x.get('name')) or m.get(one) or ''
    return {'id': it.get('id'), 'title': m.get('title') or '?', 'author': many('authors', 'authorName'), 'series': many('series', 'seriesName'), 'subtitle': m.get('subtitle') or '', 'year': m.get('publishedYear') or '', 'publisher': m.get('publisher') or '',
            'genres': ', '.join(m.get('genres') or []), 'isbn': m.get('isbn') or '', 'language': m.get('language') or '', 'description': m.get('description') or ''}


def other_book(key):
    """F3012: the page of an e-book or a drama: what Audiobookshelf holds now, or None (not of these libraries, gone, ABS away)."""
    if not (kind := other_kind(key)): return None
    lib, _, iid = str(key).partition('_')
    if not re.fullmatch(r'[\w-]+', iid): return None
    try: r = abs_get(load_settings(), f'/api/items/{iid}?expanded=1', timeout=15); it = r.json() if r.status_code == 200 else None
    except Exception: return None
    return {**_other_row(it), 'kind': kind} if isinstance(it, dict) and it.get('media') and it.get('libraryId', lib) == lib else None


def other_books(q, limit=25):
    """F3012: the e-books and dramas Audiobookshelf's own search finds: how somebody gets to the page of one of them. -> [row]"""
    from urllib.parse import quote
    s, out = load_settings(), []
    if len(q := str(q or '').strip()) < 2 or not s.get('ABS_URL') or not s.get('API_TOKEN'): return out
    for lib in dict.fromkeys(x.strip() for f in ('EBOOK_LIBRARY_IDS', 'GRAPHIC_AUDIO_LIBRARY_IDS') for x in str(s.get(f) or '').replace(';', ',').split(',') if x.strip()):
        if not (kind := other_kind(lib)): continue
        try: found = abs_get(s, f'/api/libraries/{quote(lib)}/search?q={quote(q)}&limit={limit}', timeout=15).json().get('book') or []
        except Exception: continue
        out += [{**_other_row(it), 'kind': kind, 'key': f"{lib}_{it['id']}"} for x in found if isinstance(it := (x or {}).get('libraryItem'), dict) and it.get('id')]
    return out


def set_lock(key, lock, on):
    """Add/remove a lock_<field> tag on the book (ABS media tags)."""
    s = load_settings(); iid = key.split('_', 1)[-1]
    it = abs_get(s, f'/api/items/{iid}', timeout=15).json()
    tags = list((it.get('media') or {}).get('tags') or [])
    tags = sorted(set(tags) | {lock}) if on else [t for t in tags if t != lock]
    r = requests.patch(f"{s['ABS_URL'].rstrip('/')}/api/items/{iid}/media", json={'tags': tags}, headers={'Authorization': f"Bearer {s['API_TOKEN']}"}, timeout=15)
    return r.status_code == 200


def cover_file(kind, ident, max_age, full=False):
    """Cover image for the web UI, cached on disk (the ABS token never reaches the browser).
    kind 'abs': the book's current ABS cover (ident = item id, 1 h); 'audible': the cover of an Audible product (ident = ASIN, 7 days).
    Returns (path, mimetype) or (None, None)."""
    import time
    if not re.fullmatch(r'[A-Za-z0-9_-]{6,64}', ident or ''): return None, None
    os.makedirs(COVER_DIR, exist_ok=True)
    p = os.path.join(COVER_DIR, f"{kind}_{ident}{'_full' if full else ''}.img")
    if os.path.exists(p) and time.time() - os.path.getmtime(p) < max_age and os.path.getsize(p) > 0: return p, 'image/jpeg'
    try:
        if kind == 'abs':
            r = abs_get(load_settings(), f'/api/items/{ident}/cover' + ('' if full else '?width=400'), timeout=20)
        else:
            size = '1215' if full else '500'
            api = requests.get(f'https://api.audible.com/1.0/catalog/products/{ident}', params={'response_groups': 'media', 'image_sizes': size},
                               headers={'User-Agent': 'Mozilla/5.0', 'Accept': 'application/json'}, timeout=15)
            url = ((api.json().get('product') or {}).get('product_images') or {}).get(size) if api.status_code == 200 else None
            if not url:
                for dom in ('de', 'co.uk'):  # other stores (German books)
                    api = requests.get(f'https://api.audible.{dom}/1.0/catalog/products/{ident}', params={'response_groups': 'media', 'image_sizes': size},
                                       headers={'User-Agent': 'Mozilla/5.0', 'Accept': 'application/json'}, timeout=15)
                    url = ((api.json().get('product') or {}).get('product_images') or {}).get(size) if api.status_code == 200 else None
                    if url: break
            r = requests.get(url, timeout=15) if url else None
        if r is None or r.status_code != 200 or not r.content: return (p, 'image/jpeg') if os.path.exists(p) else (None, None)
        with open(p + '.tmp', 'wb') as f: f.write(r.content)
        os.replace(p + '.tmp', p)
        return p, r.headers.get('Content-Type') or 'image/jpeg'
    except Exception:
        return (p, 'image/jpeg') if os.path.exists(p) else (None, None)


def _t(text, **kw): return text % kw if kw else text  # default (English) for the message callbacks below


def abs_test(s, t=_t):
    try:
        r = abs_get(s, '/api/libraries')
        if r.status_code == 200:
            return True, t('Connected. %(n)s libraries found.', n=len(r.json().get('libraries', [])))
        return False, t('ABS answers with HTTP %(c)s', c=r.status_code) + (' (' + t('wrong token?') + ')' if r.status_code == 401 else '')
    except requests.RequestException as e:
        return False, t('No connection: %(e)s', e=e)


def abs_libraries(s):
    try:
        r = abs_get(s, '/api/libraries')
        return [{'id': l['id'], 'name': l.get('name', l['id']), 'type': l.get('mediaType')} for l in r.json().get('libraries', [])]
    except (requests.RequestException, ValueError, KeyError):
        return []


def abs_healthy(s):
    if not s.get('ABS_URL'): return False
    try: return requests.get(f"{s['ABS_URL'].rstrip('/')}/ping", timeout=5).status_code == 200
    except requests.RequestException: return False


def hardcover_test(token, t=_t):
    try:
        r = requests.post('https://api.hardcover.app/v1/graphql', json={'query': '{ me { username } }'},
                          headers={'Authorization': token if token.lower().startswith('bearer') else f'Bearer {token}'}, timeout=15)
        if r.status_code == 200 and 'errors' not in r.json():
            me = r.json().get('data', {}).get('me')
            name = (me[0] if isinstance(me, list) and me else me or {}).get('username', '?')
            return True, t('Connected as %(n)s.', n=name)
        return False, t('Hardcover answers with HTTP %(c)s', c=r.status_code) + ': ' + r.text[:150]
    except (requests.RequestException, ValueError) as e:
        return False, t('No connection: %(e)s', e=e)


# ---------------------------------------------------------------- notifications
NOTIFY_EVENTS = ['scan_done', 'errors', 'source_off', 'review_new', 'volumes_new', 'weekly']


def notify_events(s):
    """Chosen notification events; the old 'notify_on' (errors / always) maps onto them."""
    ev = s.get('notify_events')
    if isinstance(ev, list): return set(ev)
    return {'errors', 'source_off'} | ({'scan_done'} if s.get('notify_on') == 'always' else set())


def notify(s, title, body, is_error=None, force=False):
    """Send to every Apprise URL (several targets: comma / space / new line separated)."""
    urls = [u for u in re.split(r'[\s,]+', (s.get('apprise_url') or '').strip()) if u]
    # a plain ntfy web address ('https://ntfy.example.com/topic') is what people copy from the browser: Apprise wants ntfys://
    urls = [re.sub(r'^http(s?)://', lambda m: 'ntfys://' if m.group(1) else 'ntfy://', u) if re.match(r'https?://[^/]*ntfy[^/]*/[^/]+', u) else u for u in urls]
    if not urls: return False
    if not force and is_error is not None and not (is_error and 'errors' in notify_events(s)) and 'scan_done' not in notify_events(s): return False
    try:
        import apprise
        a = apprise.Apprise()
        for u in urls: a.add(u)
        return bool(a.notify(title=title, body=body))
    except Exception:
        return False


def ntfy_check(url, title):
    """After a test: did the ntfy server really store the message? Apprise reports success for an http:// address that is only
    redirected to https (nothing stored) - so the topic is read back. Returns None (no ntfy / not readable), True or a reason."""
    m = re.match(r'(ntfys?)://(?:([^@/]+)@)?([^/]+)/([^?\s,]+)', url or '')
    if not m: return None
    scheme, cred, host, topic = ('https' if m.group(1) == 'ntfys' else 'http'), m.group(2) or '', m.group(3), m.group(4)
    auth = {'headers': {'Authorization': f'Bearer {cred}'}} if cred.startswith('tk_') else {'auth': tuple(cred.split(':', 1))} if ':' in cred else {}
    try:
        if scheme == 'http':  # a GET only reads - it shows the redirect without publishing anything
            h = requests.get(f"http://{host}/{topic}/json", params={'poll': 1, 'since': '1s'}, timeout=10, allow_redirects=False, **auth)
            if h.status_code in (301, 302, 307, 308): return 'redirect'
        g = requests.get(f"{scheme}://{host}/{topic}/json", params={'poll': 1, 'since': '2m'}, timeout=10, **auth)
        if g.status_code in (401, 403): return 'not_stored'  # no read permission -> most likely no write permission either
        if g.status_code != 200: return None
        return True if any(json.loads(l).get('title') == title for l in g.text.splitlines() if l.strip()) else 'not_stored'
    except Exception:
        return None


BRAKE_SENT = os.path.join(CONFIG_DIR, 'brake_sent.json')


def brake_notify(s):
    """F922: one message per stopped wave, whoever ran it (scan, quick mode, Goodreads background, a run started by hand) - only the user can release it. After every run;
    a message that did not get out is sent after the next one."""
    if not set(notify_events(s)) & {'errors', 'review_new'}: return
    sent = _load_json(BRAKE_SENT, {}); c = lambda x, k: (x.get('ctx') or {}).get(k)
    new = [x for x in open_queue() if x.get('kind') == 'brake' and x['id'] not in sent and c(x, 'source') != 'ebook_text_check']  # F1290: held download orders change no book, nothing to decide in a hurry
    if new and notify(s, 'ABS Ratings: mass change stopped', '\n'.join(f"🛑 The rule '{c(x, 'source')}' wants to change the field '{c(x, 'field')}' of {c(x, 'n')} more books ({c(x, 'limit')} are changed already). "
                                                                      "Without your decision on the review list these changes are dropped after 7 days." for x in new), force=True):
        _save_json(BRAKE_SENT, {**sent, **{x['id']: datetime.now().isoformat(timespec='seconds') for x in new}})


def notify_run(s, run):
    """After a full / library scan: one message with the lines of every chosen event that happened."""
    ev, summ = notify_events(s), run.get('summary') or ''
    lines = []
    if 'errors' in ev and run['status'] not in ('ok', 'stopped'): lines.append(f"❌ {run.get('subject') or 'Error'}")  # F264: Stop is no error
    if 'source_off' in ev and 'switched off' in summ or ('source_off' in ev and ' off: ' in summ):
        lines += [p.strip() for p in summ.split('|') if ' off: ' in p]
    if 'volumes_new' in ev and 'New volumes' in summ: lines += [p.strip() for p in summ.split('|') if 'New volumes' in p]
    if 'review_new' in ev:
        n = sum(1 for x in review_queue() if x.get('created_run', x.get('run')) == run.get('id') and x.get('status', 'open') == 'open' and x.get('kind') not in (NB.KIND, 'brake'))  # F900: no message for empty fields; 'run' is refreshed for old ones
        if n: lines.append(f"📝 {n} new entr{'y' if n == 1 else 'ies'} on the review list")
    if 'scan_done' in ev: lines.append(summ or run['status'])
    if lines: notify(s, run.get('subject') or f"ABS Ratings: {run['label']}", '\n'.join(dict.fromkeys(lines)), force=True)


_WEEKLY_TRY = {'t': 0.0}


def weekly_summary(s):
    """Monday morning: changes of the last 7 days, open review entries, missing volumes (once per week)."""
    if 'weekly' not in notify_events(s): return
    now = datetime.now(); wk = now.strftime('%G-W%V')
    if now.weekday() != 0 or now.hour < 8 or s.get('weekly_sent') == wk: return
    # code loop 2026-12-01 (F139): a failing send was retried every 20 s all Monday - each time reading the whole journal (100+ MB)
    if time.time() - _WEEKLY_TRY['t'] < 3600: return
    _WEEKLY_TRY['t'] = time.time()
    since = (now - timedelta(days=7)).strftime('%Y-%m-%d')
    ch, books = 0, set()
    try:
        with open(os.path.join(CONFIG_DIR, 'changes.jsonl'), encoding='utf-8', errors='replace') as f:  # F543 (round 78)
            for l in f:
                if '"dry_run": true' in l: continue
                try: e = json.loads(l)
                except ValueError: continue
                if not isinstance(e, dict): continue  # F540 (round 76): a torn line ('5', 'null') gave HTTP 500
                if str(e.get('ts') or '')[:10] >= since and e.get('field') != 'description': ch += 1; books.add(e.get('key'))
    except OSError: pass
    rep = _load_json(os.path.join(REPORT_DIR, 'missing_in_series.json'), {})
    rel = sum(1 for x in rep.get('series') or [] for m in x.get('missing') or [] if not m.get('upcoming'))
    body = f"Last 7 days: {ch} changes in {len(books)} books\nReview list: {len(open_queue())} open\nMissing volumes (released): {rel}"
    if notify(s, 'ABS Ratings: weekly summary', body, force=True):
        s2 = load_settings(); s2['weekly_sent'] = wk; save_settings(s2)


# ---------------------------------------------------------------- runs
_UNREADABLE = set()  # F134: files that exist but could not be READ (I/O error) - never overwritten until a later read works


def _load_json(path, default):
    # code loop 2026-12-01 (F134): every decision save is read-modify-write (set_decision, save_override, user drops, hidden groups ...). A file
    # that could not be read counted as empty and the save replaced it with ONE entry - all your earlier decisions gone. Now: a broken
    # (not JSON) file is copied aside once before it can be replaced; a file that could not be read at all is not written until it can.
    try:
        with open(path, encoding='utf-8') as f: out = json.load(f)
        _UNREADABLE.discard(path); return out
    except FileNotFoundError: _UNREADABLE.discard(path); return default
    except ValueError as e:
        try:
            bk = f"{path}.broken-{datetime.now():%Y%m%d}"
            if not os.path.exists(bk):
                import shutil; shutil.copy2(path, bk)
                import logging; logging.getLogger('webui').error(f"{os.path.basename(path)} is no valid JSON ({e}) - copy kept as {os.path.basename(bk)}")
        except OSError: _UNREADABLE.add(path)
        return default
    except OSError: _UNREADABLE.add(path); return default


def _save_json(path, data):
    # code loop 2026-12-01 (F132): the series task (another process) writes merge_decisions.json / merge_review.json too - one shared
    # '<file>.tmp' let two writers truncate and replace each other's half-written temp file. A temp name per process and thread.
    if path in _UNREADABLE: raise RuntimeError(f"{os.path.basename(path)} could not be read - not overwritten (F134), try again")
    tmp = f"{path}.tmp{os.getpid()}_{threading.get_ident()}"
    try:
        with open(tmp, 'w', encoding='utf-8') as f: json.dump(data, f, indent=1, ensure_ascii=False)
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp): os.remove(tmp)


def parse_env_summary():
    """last_run.env written by the script: ABS_SUBJECT='..' etc."""
    out = {}
    try:
        with open(os.path.join(CONFIG_DIR, 'last_run.env'), encoding='utf-8') as f:
            for line in f:
                if m := re.match(r"(\w+)='(.*)'$", line.strip()): out[m.group(1)] = m.group(2)
    except OSError: pass
    return out


RUN_OVERRIDABLE = {'BATCH_SIZE', 'REFRESH_DAYS', 'HARDCOVER_ENABLED', 'SERIES_MERGE', 'AUTHOR_NORMALIZE', 'UPDATE_COVERS', 'REMOVE_ROLE_CREDITS', 'REMOVE_EMPTY_AUTHORS', 'ABS_BACKUP', 'REMOVE_RATINGS', 'BRAKE', 'RATING_POSITION', 'AUDIOBOOK_YEAR'}  # start dialog
KIND_LABELS = {'full': 'Scan', 'series': 'Series & report only', 'chapters': 'Chapter check', 'item': 'Single book', 'texts': 'E-book files (night)', 'graphic': 'Graphic Audio', 'undo': 'Undo', 'apply': 'Apply test run'}


def other_script_pids(own=None):
    """PIDs of script processes (scan, apply, undo, chapter check) in this container - not the Goodreads background mode, not 'own'.
    code loop 2026-11-30 (F111): a chapter check started outside the web UI (docker exec, night job) was not seen - the 02:30 scan /
    the quick mode started next to it, two processes writing the review list and chapters."""
    out = []
    for d in glob.glob('/proc/[0-9]*'):
        try:
            pid = int(os.path.basename(d))
            if pid in (own, os.getpid()): continue
            cmd = open(f'{d}/cmdline', 'rb').read().split(b'\0')
            if not any(os.path.basename(x.decode(errors='replace')) in ('abs_ratings.py', 'abs_apply.py', 'abs_undo.py', 'chapter_check.py', 'block_links.py') for x in cmd[1:3]): continue  # F637: the link pass
            if b'GR_BACKGROUND=1' in open(f'{d}/environ', 'rb').read().split(b'\0'): continue
            out.append(pid)
        except (OSError, ValueError): continue
    return out


class RunManager:
    """Starts at most one script process at a time and keeps a small run history (webui_runs.json)."""

    def __init__(self):
        self.proc, self.current = None, None
        self.lock = threading.Lock()

    def runs(self):
        runs = _load_json(RUNS_FILE, [])
        if any(r.get('status') == 'running' for r in runs[:20]): runs = self._reconcile(runs)
        return runs

    def get(self, run_id): return next((r for r in self.runs() if r['id'] == run_id), None)

    def running(self):
        # 2026-11-24: a run started from ANOTHER process (docker exec, the CLI) is invisible to self.proc - a quick run of the
        # scheduler then ran at the same time as it (same result files). Any live script process counts.
        # F224: also while the waiter still closes a finished run (its pending job leaves the file there) - never started twice
        MB.taken(CONFIG_DIR, self.current)  # F3603
        return (self.proc is not None and self.proc.poll() is None) or self.current is not None or bool(other_script_pids(self.proc.pid if self.proc else None))

    def _reconcile(self, runs):
        """A 'running' entry whose process is gone (started by another process that ended before the script did): finished,
        with the end time and error count of its log - never 'running' for ever."""
        live = bool(other_script_pids(self.proc.pid if getattr(self, 'proc', None) and self.proc.poll() is None else None))  # F355: not our own run
        changed = False
        for r in runs[:20]:
            if r.get('status') != 'running' or (self.current and r.get('id') == self.current.get('id')) or live: continue
            lp = os.path.join(LOG_DIR, r.get('log') or '')
            try: txt, end = open(lp, encoding='utf-8', errors='replace').read()[-20000:], datetime.fromtimestamp(os.path.getmtime(lp))
            except OSError: txt, end = '', datetime.now()
            m = re.search(r'Errors: (\d+)', txt)
            r.update(end=end.isoformat(timespec='seconds'), status='ok' if m and m.group(1) == '0' else ('error' if m else 'stopped'),
                     status_reason='' if m else 'process ended without a summary')
            changed = True
        if changed:
            try:
                with _lock: _save_json(RUNS_FILE, runs[:300])
            except (OSError, RuntimeError): pass  # F144: stale-run cleanup is redone next time - every page reads runs()
        return runs

    def _save_run(self, run):
        with _lock:
            runs = [r for r in self.runs() if r['id'] != run['id']]
            runs.insert(0, run)
            _save_json(RUNS_FILE, runs[:300])

    def start(self, kind='full', dry_run=None, only_items=None, trigger='manual', label=None, undo_args=None, run_settings=None, after=None,
              pending_key=None, chain=None):
        """run_settings: values for THIS run only (start dialog), applied on top of the saved settings, never saved.
        after: [(kind, kwargs), ...] started one after the other when this run ends (review list: writes, then a scan)."""
        with self.lock:
            if self.running(): return None, 'A scan is already running.'
            GR_BG.stop()  # Goodreads background mode: never at the same time as another script (same files, same books)
            s = load_settings()
            if run_settings: s = {**s, **{k: v for k, v in run_settings.items() if k in RUN_OVERRIDABLE}}
            if not s.get('ABS_URL') or not s.get('API_TOKEN'): return None, 'ABS URL and token are missing (settings).'
            run_id = datetime.now().strftime('%Y%m%d-%H%M%S')
            known = {r.get('id') for r in self.runs()[:20]}
            while run_id in known:  # two quick runs in the same second (review list clicks): never share logs / the run entry
                time.sleep(1); run_id = datetime.now().strftime('%Y%m%d-%H%M%S')
            dry = s['DRY_RUN'] if dry_run is None else dry_run
            if kind in ('apply', 'undo'): dry = False  # F194: an undo writes (--apply) - never shown as a test run
            extra = {'RUN_ID': run_id, 'DRY_RUN': 'true' if dry else 'false'}
            if kind == 'series': extra['SERIES_ONLY'] = 'true'
            if kind == 'item' or (kind == 'full' and only_items): extra['ONLY_ITEMS'] = ','.join(only_items or [])
            if kind == 'full' and only_items: extra['FOLLOW_UP_TASKS'] = 'true'  # selection run: merges + missing volumes afterwards
            if kind == 'full' and trigger == 'quick': extra['QUICK_RUN'] = 'true'  # 2026-12-06: only quick-mode runs embed metadata (EMBED_NEW_BOOKS)
            if kind == 'ebook': extra['EBOOK_ONLY'] = 'true'  # F744: quick mode found new e-books only
            if kind == 'graphic': extra['GRAPHIC_ONLY'] = 'true'  # F1980: new books of the library Graphic Audio only
            if kind == 'texts': extra.update(EBOOK_TEXT_ONLY='true', **_texts['env'])  # F1290
            env = script_env(s, extra)
            if (run_settings or {}).get('REMOVE_RATINGS'): env['REMOVE_RATINGS'] = run_settings['REMOVE_RATINGS']  # remove-ratings task
            if (run_settings or {}).get('MOVE_RATINGS'): env['MOVE_RATINGS'] = 'true'  # F1621: every rating block to RATING_POSITION
            if (run_settings or {}).get('YEARS_NOW'): env['YEARS_NOW'] = 'true'  # F1995: the years of all audiobooks to AUDIOBOOK_YEAR
            if (run_settings or {}).get('AUTHORS_NOW'): env['AUTHORS_NOW'] = 'true'  # F1672: photo + biography of every author who lacks one
            if (run_settings or {}).get('REWRITE_RATING_SYMBOLS'): env['REWRITE_RATING_SYMBOLS'] = 'true'  # rewrite all rating symbols
            os.makedirs(LOG_DIR, exist_ok=True)
            if kind == 'undo':
                cmd = [sys.executable, '-u', os.path.join(APP_DIR, 'abs_undo.py')] + list(undo_args or [])
                log_path = os.path.join(LOG_DIR, f"undo_{run_id}.log")
            elif kind == 'chapters':  # chapter check of the library (chapter_check.py: Audible's chapters on the file's pauses)
                if only_items: env['ONLY_ITEMS'] = ','.join(only_items)
                # F356 (parallel review round 13): audio on the array only 02:00-04:00 (user rule) - by day a chapter check uses cached pauses only; a file on the cache disk (F358: the chain just swapped it) is read at any time (F671)
                env['CHAPTER_NIGHT_ONLY' if __import__('chapter_audio').audio_window_open(datetime.now()) else 'CHAPTER_CACHE_ONLY'] = 'true'  # F541: audio only while the window lasts; F3612: quick runs, too
                cmd = [sys.executable, '-u', os.path.join(APP_DIR, 'chapter_check.py')]
                log_path = os.path.join(LOG_DIR, f"run_{run_id}.log")
            elif kind == 'apply':  # apply a dry run (abs_apply.py checks every value against ABS before writing)
                env['DRY_RUN'] = 'false'
                cmd = [sys.executable, '-u', os.path.join(APP_DIR, 'abs_apply.py')] + list(undo_args or [])
                log_path = os.path.join(LOG_DIR, f"run_{run_id}.log")
            else:
                # F404 (round 34): the audio rule (pauses on the array read only 02:00-04:00) for scans too - by day a single-book / selection / review run used ffmpeg on array files
                # F3612 ('Fairest': a proof came days after the import, the quick run read the file on the array): quick mode as well. New books lie on the cache disk, which is read at any time (F671)
                env['CHAPTER_NIGHT_ONLY' if __import__('chapter_audio').audio_window_open(datetime.now()) else 'CHAPTER_CACHE_ONLY'] = 'true'  # F541
                if trigger == 'quick' and 'cover' in str(label or '').lower(): env['QUICK_COVERS'] = 'true'  # such a run takes no new books (more_books)
                cmd = [sys.executable, '-u', os.path.join(APP_DIR, 'abs_ratings.py')]
                log_path = os.path.join(LOG_DIR, f"run_{run_id}.log")
            # F631: AUDIO_READ_ANYTIME (run setting of ONE run the user starts on purpose) lifts the 02:00-04:00 audio rule for that run only;
            # never inherited from the container's environment
            env.pop('AUDIO_READ_ANYTIME', None)
            if (run_settings or {}).get('AUDIO_READ_ANYTIME') and kind not in ('undo', 'apply'):
                env.pop('CHAPTER_CACHE_ONLY', None); env.pop('CHAPTER_NIGHT_ONLY', None); env['AUDIO_READ_ANYTIME'] = 'true'
            # F1109: EBOOK_TEXT_NOW = files (run setting of ONE full run started on purpose): the text check of the e-book stock at any hour, up to so many files that day
            # review: never a selection, a scheduled / quick start. A waiting job may (the way it is started from outside): after a restart it goes on, each file is read once
            if kind == 'full' and trigger == 'manual' and not only_items and str(n_ := (run_settings or {}).get('EBOOK_TEXT_NOW') or '').isdigit() and int(n_): env.update(EBOOK_TEXT_CHECK='all', EBOOK_TEXT_PER_NIGHT=str(int(n_)))
            env.pop('CREDIT_PAGES_NOW', None)  # F1901: the same for the first pages (co-authors, title pages) of the stock
            if kind == 'full' and trigger == 'manual' and not only_items and re.fullmatch(r'[1-9]\d{0,4}', str((run_settings or {}).get('CREDIT_PAGES_NOW') or '')): env['CREDIT_PAGES_NOW'] = str(int(run_settings['CREDIT_PAGES_NOW']))
            # F1682: AUTHOR_EBOOKS_NOW = files, AUTHOR_EBOOKS_UNTIL = 'YYYY-MM-DD HH:MM' (both only with AUTHORS_NOW, one full run started on purpose or waiting in pending_items.json): 'About the author' in the e-books of the stock by day
            env.pop('AUTHOR_EBOOKS_NOW', None); env.pop('AUTHOR_EBOOKS_UNTIL', None); rs_ = run_settings or {}
            if kind == 'full' and trigger == 'manual' and not only_items and rs_.get('AUTHORS_NOW') and re.fullmatch(r'[1-9]\d{0,4}', str(rs_.get('AUTHOR_EBOOKS_NOW') or '')):
                until_ = str(rs_.get('AUTHOR_EBOOKS_UNTIL') or '')
                if not until_ or re.fullmatch(r'\d{4}-\d\d-\d\d \d\d:\d\d', until_): env.update(AUTHOR_EBOOKS_NOW=str(int(rs_['AUTHOR_EBOOKS_NOW'])), AUTHOR_EBOOKS_UNTIL=until_)   # an unreadable date: no reading by day
            out = open(os.path.join(LOG_DIR, f"console_{run_id}.log"), 'w', encoding='utf-8')
            self.proc = subprocess.Popen(cmd, cwd=APP_DIR, env=env, stdout=out, stderr=subprocess.STDOUT,
                                         start_new_session=True)
            run = {'id': run_id, 'kind': kind, 'label': label or KIND_LABELS.get(kind, kind), 'dry_run': dry,
                   'trigger': trigger, 'items': (only_items or [])[:50], 'n_items': len(only_items or []), 'run_settings': run_settings or {}, 'start': datetime.now().isoformat(timespec='seconds'),
                   'end': None, 'status': 'running', 'log': os.path.basename(log_path),
                   'console': f"console_{run_id}.log", 'summary': ''}
            run['chain'] = chain or run_id  # F224: the follow-up jobs of this start (dropped when it is stopped)
            if pending_key: run['pending_key'] = pending_key
            self.current = run
            # code loop 2026-12-01 (F156): the process runs already - a refused save (F134) must not keep the waiter from starting (the run's
            # end was never recorded and the caller got an error page)
            try: self._save_run(run)
            except Exception: _loop_error('Run start (runs.json)')
            # F200 (parallel review 2026-12-02): the follow-up jobs lived only in memory - a container restart while the first one ran lost them
            # (their decisions were saved, nothing was written). They wait in the pending file; start_pending starts them one by one
            for k_, kw_ in (after or []):
                try: pend_job(k_, kw_, chain=run['chain'])
                except Exception: _loop_error('Pending jobs')
            threading.Thread(target=self._wait, args=(run, out, s, []), daemon=True).start()
            return run_id, None

    def _wait(self, run, out, s, after=()):
        rc = self.proc.wait()
        out.close(); MB.taken(CONFIG_DIR, run)  # F3603
        # last_run.env is written by abs_ratings.py only: an apply / undo run, or a scan that died before writing it, must not show
        # (and be marked 'error' by) the summary of an EARLIER scan
        envp = os.path.join(CONFIG_DIR, 'last_run.env')
        try: fresh = os.path.getmtime(envp) >= datetime.fromisoformat(run['start']).timestamp() - 1
        except (OSError, ValueError, KeyError): fresh = False
        summary = parse_env_summary() if run['kind'] in ('full', 'series', 'item') and fresh else {}
        if not os.path.exists(os.path.join(LOG_DIR, run['log'])): run['log'] = run['console']
        run.update(end=datetime.now().isoformat(timespec='seconds'), returncode=rc,
                   status='stopped' if rc in (-15, -9) else ('warning' if rc == 0 and summary.get('ABS_ICON') == 'warning'
                                                             else ('ok' if rc == 0 and summary.get('ABS_ICON') != 'alert' else 'error')),
                   status_reason=summary.get('ABS_HEADER', '') if summary.get('ABS_ICON') in ('warning', 'alert') else '',
                   summary=summary.get('ABS_REPORT_BODY', ''), subject=summary.get('ABS_SUBJECT', ''))
        if run['kind'] == 'undo' and rc == 0: run['status'] = 'ok'
        if run['kind'] == 'apply' and rc in (1, 3):
            try: reopen_failed_review(list(getattr(self.proc, 'args', None) or []))
            except Exception: _loop_error('Review apply failed (decisions reopened)')
        if run['kind'] in ('undo', 'apply') and rc == 2:  # F241: some changes skipped (changed again since / locked / conflict)
            run.update(status='warning', status_reason='some changes were skipped (changed since, locked or not readable) - see the log')
        # code loop 2026-12-01 (F143): a save that fails (F134: runs.json could not be read) must never leave the run 'current' for good -
        # no scan could start again
        try: self._save_run(run)
        except Exception: _loop_error('Run end (runs.json)')
        finally:
            # F224 (parallel review round 3): F200 lost the Stop - the follow-ups waited in the pending file and started 20 s later; and the
            # job just started left the file at its start (a restart then lost it). Now: a finished job leaves the file at its END, a
            # STOPPED run also drops the rest of its chain
            try:
                with _lock:
                    p_ = [j for j in _load_json(PENDING_FILE, []) if isinstance(j, dict) and j.get('kind')]
                    keep_ = [j for j in p_ if json.dumps(j, sort_keys=True) != run.get('pending_key')
                             and not (run['status'] == 'stopped' and j.get('chain') and j.get('chain') == run.get('chain'))]
                    if len(keep_) != len(p_): _save_json(PENDING_FILE, keep_)
            except Exception: _loop_error('Pending jobs')
            if self.current is run: self.current = None  # F198: never the NEXT run's record
            if run['kind'] == 'texts': texts_ended(run)  # F1290
        if run['kind'] in ('full', 'series'):
            notify_run(s, run)
            if s.get('GCAL_ENABLED'): calendar_sync(load_settings())  # never raises: a calendar problem must not touch the run
        try: brake_notify(s)  # F922
        except Exception: _loop_error('Mass-change brake (message)')
        if after and run['status'] != 'stopped':
            k_, kw_ = after[0]
            res_ = self.start(k_, after=after[1:], **kw_)
            if isinstance(res_, tuple) and res_[1]:  # code loop 2026-12-01 (F119): another script runs (docker exec / night job) - the rest of the chain waits instead of being lost
                for k2_, kw2_ in after: pend_job(k2_, kw2_)

    def stop(self):
        # F197 (parallel review 2026-12-02): a run started OUTSIDE the web UI made running() true, but self.proc was None (500 error) or an
        # old finished process ('being stopped' while the run went on). Own process: its group; otherwise the outside script processes
        if self.proc is not None and self.proc.poll() is None:
            try: os.killpg(self.proc.pid, signal.SIGTERM)
            except (ProcessLookupError, PermissionError): self.proc.terminate()
            return True
        pids = other_script_pids(None)
        for p in pids:
            try: os.kill(p, signal.SIGTERM)
            except (ProcessLookupError, PermissionError): pass
        return bool(pids)


RUNNER = RunManager()


# ---------------------------------------------------------------- scheduler
def next_run_time(s, now=None):
    now = now or datetime.now()
    if not s.get('schedule_enabled'): return None
    if s.get('schedule_mode') == 'cron':
        try:
            from croniter import croniter
            return croniter(s.get('schedule_cron') or '30 2 * * *', now).get_next(datetime)
        except Exception:
            return None
    days = [int(d) for d in (s.get('schedule_days') or [])]
    try:
        hh, mm = [int(x) for x in (s.get('schedule_time') or '02:30').split(':')]
        now.replace(hour=hh, minute=mm)  # F265: 24:00 / 7:60 raised in every page's header
    except ValueError: return None
    for add in range(0, 8):
        d = now + timedelta(days=add)
        cand = d.replace(hour=hh, minute=mm, second=0, microsecond=0)
        if cand > now and cand.weekday() in days: return cand
    return None


PENDING_FILE = os.path.join(CONFIG_DIR, 'pending_items.json')


def pend_items(keys):
    """code loop 2026-12-01 (F116): a review-list 'accept' while a scan runs promised 'written with the next scan' - but the next scan only
    takes a book that is due (up to REFRESH_DAYS later). These books wait here; the scheduler starts one real single-book run for them as
    soon as no scan runs (start_pending)."""
    pend_job('item', {'dry_run': False, 'only_items': list(keys), 'label': 'books from the review list (waited for a scan)',
                      'run_settings': {'ABS_BACKUP': False}})


def pend_job(kind, kw, chain=None):
    """F117: any review-list job whose decision is already saved (apply of a title / ISBN / authors / series change, ASIN runs) waits
    here when a scan runs - before, the entry left the list and nothing was written. Single-book runs are merged into one."""
    with _lock:
        p = [j for j in _load_json(PENDING_FILE, []) if isinstance(j, dict) and j.get('kind')]
        run_key_ = (RUNNER.current or {}).get('pending_key')  # F257: the running job's entry gets no new books (they ran twice)
        if kind == 'item' and (same := next((j for j in p if j['kind'] == 'item' and j.get('chain') == chain
                                             and json.dumps(j, sort_keys=True) != run_key_), None)):
            same['kw']['only_items'] = list(dict.fromkeys(same['kw'].get('only_items', []) + list(kw.get('only_items') or [])))
        else: p.append(dict({'kind': kind, 'kw': kw}, **({'chain': chain} if chain else {})))
        _save_json(PENDING_FILE, p)


def start_pending():
    if RUNNER.running(): return None
    with _lock:
        p = [j for j in _load_json(PENDING_FILE, []) if isinstance(j, dict) and j.get('kind')]
    if not p: return None
    started_ = [json.dumps(j, sort_keys=True) for j in p]  # as on the file (before the label below)
    for j in p:
        if j['kind'] == 'item': j['kw']['label'] = f"{len(j['kw'].get('only_items') or [])} books from the review list (waited for a scan)"
    # code loop 2026-12-01 (F124): RUNNER.start takes RUNNER.lock and then _lock (_save_run) - calling it while holding _lock could
    # deadlock against a start from a web request (RUNNER.lock -> _lock). Started outside _lock; only the started jobs leave the list
    # F200/F224: one job at a time; it stays in the file until its run ENDS (a restart while it runs starts it again)
    new_id, err = RUNNER.start(p[0]['kind'], pending_key=started_[0], chain=p[0].get('chain'), **p[0]['kw'])
    return new_id


_LOOP_ERRS = set()

def _loop_error(where):
    """code loop 2026-11-30 (F105): the background loops swallowed every error - a broken schedule setting stopped all scheduled scans
    without a trace. Each distinct error is logged once (traceback) - no flood every 20 s."""
    import logging, traceback
    msg = traceback.format_exc()
    key = (where, msg.strip().splitlines()[-1] if msg.strip() else '')
    if key in _LOOP_ERRS: return
    _LOOP_ERRS.add(key)
    logging.getLogger('webui').error(f"{where} loop error (logged once):\n{msg}")


def chapter_auto_keys(s, listing=None):
    """F631 (user decision 2026-12-08: chapters on the file's pauses automatically whenever that is safe): the books the scheduled scan's
    chapter follow-up checks - every book with an open 'chapters' review entry, and every book whose audio file changed since its last
    chapter check (quick mode off, or its check could not read the file). listing: {lib: [items]} (tests); None = ABS is asked."""
    if not s.get('MATCH_CHAPTERS', True) or os.getenv('CHAPTER_AUTO_ALIGN', 'true').lower() != 'true': return []
    q = _load_json(os.path.join(CONFIG_DIR, 'review_queue.json'), [])
    keys = [x['key'] for x in (q if isinstance(q, list) else []) if isinstance(x, dict) and x.get('kind') == 'chapters'
            and x.get('status', 'open') == 'open' and x.get('key')]
    # F712 (user 2026-12-18): books whose chapters are Audible's list as listed (a few seconds off) - laid on the file's pauses at night
    ref_ = _load_json(os.path.join(CONFIG_DIR, 'cache', 'chapter_refine.json'), {})
    keys += [k for k in (ref_ if isinstance(ref_, dict) else {}) if k]
    prints = _load_json(CHAPTER_FILES, {})
    emb, sus_, upd = EN.load(EN.embedded_file(CONFIG_DIR)), [], {}  # F633; sus_: another print in the listing
    ipaths = _load_json(os.path.join(CONFIG_DIR, 'item_paths.json'), {})
    ipaths = ipaths if isinstance(ipaths, dict) else {}
    # F714 (user 2026-12-18: 'die Kapitel für ALLE Bücher so gut wie möglich'): Audible's chapter lists were cached only by the one library-wide
    # chapter check of 2026-11-25..30 - books added later / a failed answer were never compared again. Every night the books whose cached
    # list is missing or due (30 days; a failed answer after 1 day) join the follow-up, at most CHAPTER_ROLL_MAX (300) - the whole library
    # in about two weeks, then kept current. A book whose chapters already fit only costs the list request (no audio read)
    acache_ = _load_json(os.path.join(CONFIG_DIR, 'cache', 'audible_chapters.json'), {})
    acache_ = acache_ if isinstance(acache_, dict) else {}
    try: roll_max_ = max(0, int(os.getenv('CHAPTER_ROLL_MAX', '300') or 300))
    except ValueError: roll_max_ = 300
    now_, roll_ = time.time(), []
    listed, marks_, bare_ = {}, _load_json(os.path.join(CONFIG_DIR, 'cache', 'chapter_marks3391.json'), {}), []  # F1140; F3391: books without an ASIN whose file nobody has looked at yet
    marks_ = marks_ if isinstance(marks_, dict) else {}
    for lib in [l.strip() for l in (s.get('LIBRARY_IDS') or '').replace(';', ',').split(',') if l.strip()]:
        try: items = (listing or {}).get(lib) if listing is not None else (abs_get(s, f'/api/libraries/{lib}/items', timeout=60).json().get('results') or [])
        except (requests.RequestException, ValueError): continue  # the review entries still go
        for it in items or []:
            asin_ = str((((it.get('media') or {}).get('metadata') or {}).get('asin')) or '').strip().upper()
            if asin_ and roll_max_:
                e_ = acache_.get(asin_)
                age_ = now_ - float((e_ or {}).get('ts') or 0) if isinstance(e_, dict) else 1e12
                if not isinstance(e_, dict) or age_ > 30 * 86400 or (not e_.get('aud') and age_ > 86400):
                    roll_.append((-age_, f"{lib}_{it.get('id')}"))
            k, fp = f"{lib}_{it.get('id')}", file_print(it)
            if fp: listed[k] = it
            if fp and not asin_ and not ((m_ := marks_.get(k)) and (EN.same_print(m_, fp) or EN.embed_only_change(k, m_, fp, emb))) and not ((p_ := (ipaths.get(k) or [None])[0]) and it.get('path') and p_ != it.get('path')): bare_.append(k)  # not for our own embed (F633), not for another folder behind the entry (F318)
            if not fp or not isinstance(prints, dict) or k not in prints or EN.same_print(prints[k], fp): continue
            if EN.embed_only_change(k, prints[k], fp, emb):  # F633: our embed (same length), no replaced file; the look below stores its print
                if not it.get('updatedAt'): upd[k] = fp  # no look without it
                continue
            old_p = (ipaths.get(k) or [None])[0]
            if old_p and it.get('path') and old_p != it.get('path'): continue  # F318: another folder behind the entry - no in-place swap
            sus_.append(k)
    prints = prints if isinstance(prints, dict) else {}
    keep_, deep_, seen_ = look1140(s, listed, prints, emb, 20000, first=sus_)  # F1140; F633: the print of an embedded file is stored - no chapter run for it
    if save_prints1140(prints, {**upd, **keep_}): looked1140(seen_, listed)
    keys += [k for k in sus_ if k not in keep_]
    keys += [k for k, _ in deep_ if not ((old_p := (ipaths.get(k) or [None])[0]) and listed[k].get('path') and old_p != listed[k].get('path'))]
    try: keys += __import__('text_chapters').pending(CONFIG_DIR, listed.items())  # F1150: chapter marks the chain found with the text of the e-book
    except Exception: _loop_error('Chapters from the text')
    try: keys += __import__('chapter_audio').finer_due3191(CONFIG_DIR, listed)  # F3191
    except Exception: _loop_error('Finer chapters')
    keys += [k for _, k in sorted(roll_)[:roll_max_]]  # F714: never-compared (missing list) first, then the oldest lists
    keys += bare_[:roll_max_]
    try: keys += [k for k in __import__('chapter_verdict').open_keys(CONFIG_DIR) if k in listed]  # F3614: never measured; F3615: poor names
    except Exception: _loop_error('Chapter verdicts')
    _first3620['key'] = next(iter(sorted(listed)), None)
    return list(dict.fromkeys(keys))


_first3620 = {'key': None}  # F3620: any book of the library


def scheduled_after(s):
    """F631: the chapter follow-up of the scheduled scan (None when there is nothing to align). It reads audio only inside 02:00-04:00
    (CHAPTER_NIGHT_ONLY / CHAPTER_CACHE_ONLY, RunManager.start) - outside it only the pauses measured before."""
    try: keys = chapter_auto_keys(s)
    except Exception:
        _loop_error('Chapter follow-up'); return None
    if not keys and _first3620['key'] and not os.path.exists(os.path.join(CONFIG_DIR, 'chapter_verdicts3614.json')): keys = [_first3620['key']]  # F3620: the first look over the library comes at the end of a chapter check, whatever else is due
    if not keys: return None
    return [('chapters', {'only_items': keys, 'trigger': 'schedule', 'run_settings': {'ABS_BACKUP': False},
                          'label': f'Scheduled: chapter alignment ({len(keys)} book(s): open chapter entries / replaced files)'})]


def scheduler_loop():
    planned = None
    while True:
        try:
            s = load_settings()
            nxt = next_run_time(s)
            if planned and datetime.now() >= planned:
                # switched off just before the slot: no run. F539 (round 76): another run busy at the slot (a quick run at 02:28) -
                # the scan starts as soon as it is free (it held the slot for 24 h); given up only 4 h after the slot
                if not s.get('schedule_enabled'): planned = None
                elif not RUNNER.running(): RUNNER.start('full', trigger='schedule', label='Scheduled scan', after=scheduled_after(s)); planned = None  # F631
                elif datetime.now() >= planned + timedelta(hours=4): planned = None
            if planned is None or planned > datetime.now():  # a changed time / day / cron moves the planned slot (later too, not only earlier)
                planned = nxt
        except Exception:
            _loop_error('Scheduler')
        # code loop 2026-12-01 (F138): the slot was planned AFTER these helpers - one that kept failing (weekly mail, an unreadable pending
        # file) stopped every scheduled scan without a word. Each helper on its own now, the schedule first
        for name_, fn_ in (('Waiting jobs', start_pending), ('Quick mode', lambda: quick_poll(s)), ('E-book files', lambda: texts_poll(s)), ('Weekly summary', lambda: weekly_summary(s)),
                           ('Log cleanup', lambda: cleanup_logs(s))):
            try: fn_()
            except Exception: _loop_error(name_)
        time.sleep(20)


_quick = {'t': 0, 'tried': {}, 'cover': {}, 'dry_new': set(), 'embed': {}, 'embed_wait': set(), 'again_seen': {}}  # embed: key -> embed runs started (2026-12-06)  # F317: dry_new = new books a DRY_RUN quick run already tried  # cover: key -> failed-try count a retry was started for

def file_print(item):
    """= chapter_audio.file_print (the web UI does not import the script modules; tests/test_chapter_files.py keeps both equal)."""
    return EN.file_print(item)
CHAPTER_FILES = os.path.join(CONFIG_DIR, 'cache', 'chapter_files.json')  # written by chapter_check.py (FILES_FILE)
FILES_SEEN = 'chapter_files_seen.json'  # F1140, beside CHAPTER_FILES: {key: ABS's updatedAt of the item when its files were looked at; [updatedAt] = something is open there}


MASS1140 = 100  # so many files with only a new file time in one look: a restored backup or a copied share, not the chain


def look1140(s, listed, prints, emb, most, first=(), skip=()):
    """F1140 ('Wolves of the Calla': the chain put the parts of the file in the right order, same size, same length - the listing shows no difference): the file times
    and the chapters stand only in the full item. Asked for the items whose updatedAt (ABS sets it at every change it finds in a folder) is not the one of the last
    look, 500 at once, at most `most` in one go; books with something open are looked at every time.
    listed: {key: listing item}; first: looked at in any case, before the others; skip: nothing to ask again. -> ({key: print to keep quietly}, [(key, print)] another file / chapters past the end of the file, {key: seen})."""
    seen = _load_json(os.path.join(os.path.dirname(CHAPTER_FILES), FILES_SEEN), {}); seen = seen if isinstance(seen, dict) else {}
    due = sorted((k for k, it in listed.items() if it.get('updatedAt') and file_print(it) and (seen.get(k) != it['updatedAt'] or k in first) and not (k in skip and seen.get(k) == [it['updatedAt']])),
                 key=lambda k: (k not in first, not isinstance(seen.get(k), list), listed[k]['updatedAt']))[:most]
    keep, changed, new, timed = {}, [], {}, []
    for i in range(0, len(due), 500):
        part = {listed[k]['id']: k for k in due[i:i + 500]}
        try:
            r = requests.post(f"{s['ABS_URL'].rstrip('/')}/api/items/batch/get", json={'libraryItemIds': list(part)}, headers={'Authorization': f"Bearer {s['API_TOKEN']}"}, timeout=120)
            got = r.json().get('libraryItems') if r.status_code == 200 else None
        except (requests.RequestException, ValueError, AttributeError): got = None
        if not got: break  # the next look asks again
        for d in got:
            k = part.get(d.get('id')) if isinstance(d, dict) else None; fp = file_print(d) if k else None
            if not fp: continue
            at, old = listed[k]['updatedAt'], prints.get(k)
            if EN.past_end(d) and not EN.chapters_locked(d): changed.append((k, fp)); new[k] = [at]
            elif not old or EN.same_audio(old, d) or EN.embed_only_change(k, old, fp, emb):
                new[k] = at
                if old != fp: keep[k] = fp  # a print from before F1140 gets its file time without a check
            else:
                changed.append((k, fp)); new[k] = [at]
                if str(old).split('|')[:2] == fp.split('|')[:2]: timed.append((k, fp, at))
    if len(timed) > MASS1140:
        import logging; logging.getLogger('webui').warning(f"{len(timed)} audio files have a new file time at the same size and length: a restored backup or a copied share - their chapters stay, no check (F1140)")
        for k, fp, at in timed: keep[k], new[k] = fp, at
        changed = [c for c in changed if c[0] not in keep]
    return keep, changed, new


def looked1140(new, listed=()):
    """Kept only when something is new; books that left a listed library go."""
    p = os.path.join(os.path.dirname(CHAPTER_FILES), FILES_SEEN)
    try:
        cur = _load_json(p, {}); cur = cur if isinstance(cur, dict) else {}; libs = {k.partition('_')[0] for k in listed}
        out = {k: v for k, v in {**cur, **new}.items() if k in listed or k.partition('_')[0] not in libs}
        if out != cur: os.makedirs(os.path.dirname(p), exist_ok=True); _save_json(p, out)
    except (OSError, RuntimeError): pass


def save_prints1140(read, new):
    """The prints of `new`, but never over one that another process stored since `read` was loaded (the look takes seconds). False = not saved."""
    if not new: return True
    try:
        os.makedirs(os.path.dirname(CHAPTER_FILES), exist_ok=True); cur = _load_json(CHAPTER_FILES, {}); cur = cur if isinstance(cur, dict) else {}
        cur.update({k: v for k, v in new.items() if cur.get(k) == read.get(k)}); _save_json(CHAPTER_FILES, cur); return True
    except (OSError, RuntimeError): return False  # (never in the way of the new books - F157: also a save F134 refuses)


def full_items3612(s, ids):
    """{item id: full item} in one request; {} when ABS does not answer."""
    if not ids: return {}
    try:
        r = requests.post(f"{s['ABS_URL'].rstrip('/')}/api/items/batch/get", json={'libraryItemIds': ids}, headers={'Authorization': f"Bearer {s['API_TOKEN']}"}, timeout=120)
        return {d['id']: d for d in r.json().get('libraryItems') or [] if isinstance(d, dict) and d.get('id')} if r.status_code == 200 else {}
    except (requests.RequestException, ValueError, AttributeError): return {}


def embed_again_due1795(s, listed, emb_done, tries, queue, dec, pend, mrv, mdec):
    """F1795: recent, embedded books whose files lie on the cache pool and whose title / subtitle / authors / narrators / series / genres / chapters changed since. The full items
    are asked in one request and only of books ABS has touched since the last look. -> {key: name for the count of started runs} (at most EN.AGAIN_RUN)"""
    import chapter_audio as CA
    if EN.pool_busy1795(CONFIG_DIR) or EN.mover_time1795() or not os.path.isdir(CA.CACHE_BOOKS_ROOT): return {}  # (the pool first: every look notes a full one)
    root, now, look = CA.DATA_BOOKS_ROOT.rstrip('/') + '/', time.time(), []
    for k, it in listed.items():
        p = str(it.get('path') or '')
        if k in emb_done and k not in pend and (EN.age_sec(it, now) or EN.AGAIN_SEC + 1) <= EN.AGAIN_SEC and _quick['again_seen'].get(k) != (it.get('updatedAt'), emb_done[k]) \
                and p.startswith(root) and '..' not in p and os.path.exists(os.path.join(CA.CACHE_BOOKS_ROOT, p[len(root):])): look.append(k)
    if not look: return {}
    look = sorted(look, key=lambda k: listed[k].get('updatedAt') or 0)[:200]
    got = full_items3612(s, [listed[k]['id'] for k in look])
    vals, due = EN.embedded_values1795(CONFIG_DIR, look, emb_done), {}
    for k in look:
        it = got.get(listed[k]['id'])
        if not it: continue
        e = vals.get(k); diff = EN.changed1795(e['values'], it) if e else []
        why = ('unchanged', True) if not diff else EN.again_why_not1795(it, e, diff, k, CONFIG_DIR) or EN.why_not(k, it, emb_done, tries, queue, decisions=dec, journal=EN.journal_file(CONFIG_DIR), merge_review=mrv, merge_decisions=mdec, again=True)
        name = f"{k}|{zlib.crc32(repr(EN.item_values1795(it)).encode()):08x}"
        if why is None and _quick['embed'].get(name, 0) >= EN.MAX_TRIES: why = ('the runs did not embed it', True)
        if why is None: due[k] = name
        elif why[1]: _quick['again_seen'][k] = (listed[k].get('updatedAt'), emb_done[k])
    if due:  # somebody listens: not due and not counted - the next look asks again
        ids = EN.listening1795(lambda p: abs_get(s, p, timeout=30).json())
        due = {k: n for k, n in due.items() if not EN.heard1795(got[listed[k]['id']], ids)}
    return dict(list(due.items())[:EN.AGAIN_RUN])


LOOKS2390, PROOFS2390 = 'proof_looks2390.json', {'spoken_narrators.json': 's', 'proven_editions.json': 'p'}


def proofs_due2390(listed, hist):
    """F2390 (22 books in 10 days, some hours to a day after the proof): the chain has heard a narrator or proven an edition for a book that is already known: it gets one quick run now, not at the next run over the library.
    Hourly. Only a transcript that names somebody the book does not show (a misheard name does not count) or a proof with another ASIN; each entry once ({kind:item: mark}); the run itself decides as always. An entry for a book that is
    not here yet, or stands in another folder, waits. The first look only takes down what is there. -> ([keys], {marks of these})"""
    import difflib, hashlib
    if time.time() - _quick.get('proof_t', 0) < 3600: return [], {}
    _quick['proof_t'] = time.time(); p_ = os.path.join(CONFIG_DIR, LOOKS2390); seen = _load_json(p_, None); first = not isinstance(seen, dict); seen = {} if first else seen; wait_ = False
    f_ = lambda n: re.sub(r'\W', '', str(n or '').lower()); by, keys, marks, quiet = {k.partition('_')[2]: k for k in listed}, [], {}, {}
    for file, kind in PROOFS2390.items():
        d = _load_json(f2_ := os.path.join(CONFIG_DIR, file), None); wait_ |= not isinstance(d, dict) and os.path.isfile(f2_)
        for i, e in (d.items() if isinstance(d, dict) else ()):
            if not isinstance(e, dict): continue
            what = [e.get('path'), e.get('duration'), e.get('heard'), e.get('confirmed')] if kind == 's' else [e.get('asin'), e.get('date'), e.get('audio_bytes')]
            m_, n = hashlib.sha1(json.dumps(what, sort_keys=True, default=str).encode()).hexdigest()[:12], f'{kind}:{i}'
            if seen.get(n) == m_: continue
            if first: quiet[n] = m_; continue
            if (k := by.get(i)) is None or k not in hist or str(e.get('path') or '').strip('/') != str(listed[k].get('path') or '').strip('/'): continue
            media = listed[k].get('media') or {}; md = media.get('metadata') or {}; tags = set(media.get('tags') or [])
            shown = [f_(x) for x in str(md.get('narratorName') or '').split(',') if f_(x)]; heard = [f_(x) for x in e.get('confirmed') or e.get('heard') or [] if f_(x)] if kind == 's' else []
            new = any(not any(difflib.SequenceMatcher(None, h, x).ratio() >= 0.6 for x in shown) for h in heard) if kind == 's' else e.get('asin') != md.get('asin')
            if not new or tags & {'lock_all', 'lock_metadata', 'lock_narrators' if kind == 's' else 'lock_asin'}: quiet[n] = m_; continue
            marks[n] = m_
            if k not in keys: keys.append(k)
    if first and wait_: _quick['proof_t'] = 0; return [], {}  # the chain is writing one of them: taken down at the next poll, else all its old entries would count as new an hour later
    if quiet or first: _save_json(p_, {**seen, **quiet})
    return keys, marks


def moved2391(lib, its):
    """F2391: the e-books Audiobookshelf has read again because they were only moved (cache -> array, every night after 2 o'clock): same path and size, another ctime than in the state the last run kept (ebook_meta.snapshot803). -> {(key, ctime)}"""
    p = os.path.join(CONFIG_DIR, 'ebook_snapshot.json')
    try: sig = (os.path.getmtime(p), os.path.getsize(p))
    except OSError: return set()
    if _quick.get('snap', (None,))[0] != sig: _quick['snap'] = (sig, {k: (e.get('p'), e.get('s'), e.get('c')) for k, e in (_load_json(p, {}) or {}).items() if isinstance(e, dict)})
    old = _quick['snap'][1]
    return {(k, it.get('ctimeMs')) for it in its if (o := old.get(k := f"{lib}_{it.get('id')}")) and o[:2] == (it.get('path'), it.get('size')) and o[2] and o[2] != it.get('ctimeMs')}


def quick_pause3609():
    """F3609 (2027-01-01: the audiobook chain converts files at night and never got its turn): while its file quick_pause is there and younger than 2 hours, no new quick run starts between 02:45 and 04:00 local time. Runs by the
    schedule or by hand and a run that works already are not touched. No file, an older one, another time, not readable = no pause."""
    if not '02:45' <= datetime.now().strftime('%H:%M') < '04:00': return False
    try: return -300 < time.time() - os.path.getmtime(os.path.join(CONFIG_DIR, 'quick_pause')) < 2 * 3600
    except OSError: return False


def quick_poll(s):
    """Quick mode: every QUICK_MODE_MINUTES look for books that were never checked and process them at once (1 ABS listing request)."""
    every = int(s.get('QUICK_MODE_MINUTES') or 0)
    if every <= 0 or time.time() - _quick['t'] < every * 60: return
    if RUNNER.running():
        _quick_state('busy', pids=other_script_pids(RUNNER.proc.pid if RUNNER.proc else None), own=bool(RUNNER.proc and RUNNER.proc.poll() is None))
        return
    if quick_pause3609(): _quick_state('paused'); return  # F3609: its time stays as it was: the first look comes right after the pause, and texts_poll waits as well
    _quick['t'] = time.time()
    hist = _load_json(os.path.join(CONFIG_DIR, 'rating_history.json'), {})
    failed = _load_json(os.path.join(CONFIG_DIR, 'failed_history.json'), {})
    prints = _load_json(CHAPTER_FILES, {})
    ipaths = _load_json(os.path.join(CONFIG_DIR, 'item_paths.json'), {})
    ipaths = ipaths if isinstance(ipaths, dict) else {}
    new, changed, add, cover_due = [], [], {}, []
    listed, deep = {}, bool(s.get('MATCH_CHAPTERS')) and not s.get('DRY_RUN')  # F1140; deep: what the listing does not show is looked up
    retry = _load_json(os.path.join(CONFIG_DIR, 'cover_retry.json'), {})
    retry = retry if isinstance(retry, dict) else {}
    # user decision 2026-12-06 (EMBED_NEW_BOOKS): a checked new book whose embed had to wait (no ASIN yet, open review entry, ABS busy,
    # failed try) gets another quick run once it is ready - the script embeds at its end; never after 24 h in ABS (files on the array)
    emb_on = bool(s.get('EMBED_NEW_BOOKS')) and not s.get('DRY_RUN')
    emb_done, emb_tries = (EN.load(EN.embedded_file(CONFIG_DIR)), EN.load(EN.tries_file(CONFIG_DIR))) if emb_on else ({}, {})
    emb_all = emb_done if emb_on else EN.load(EN.embedded_file(CONFIG_DIR))  # F633: also with the switch off (books embedded before)
    emb_queue = _load_json(os.path.join(CONFIG_DIR, 'review_queue.json'), []) if emb_on else []
    emb_dec = queue_decisions() if emb_on else {}  # F546 (round 84): a decided entry (still 'open' in the queue file) blocks only an unwritten accept
    emb_pend = EN.pending_keys(CONFIG_DIR) if emb_on else set()  # F548
    emb_waits = EN.load_waits1851(CONFIG_DIR) if emb_on else {}  # F1851
    emb_mrv, emb_mdec = (review(), decisions()) if emb_on else ({}, {})  # F549 (round 86): undecided series-task review entries block too
    embed_due = []
    for lib in [l.strip() for l in (s.get('LIBRARY_IDS') or '').replace(';', ',').split(',') if l.strip()]:
        try:
            for it in abs_get(s, f'/api/libraries/{lib}/items', timeout=60).json().get('results') or []:
                k = f"{lib}_{it['id']}"
                if MB.unchecked(k, it, hist, failed):  # F3603: a running quick run asks the same
                    if not (s.get('DRY_RUN') and k in _quick['dry_new']): new.append(k)  # F317: a test run writes no history - once per book  # F219: lock_all never recorded - quick mode started a run every N minutes
                elif (r_ := retry.get(k)) and (r_.get('replace') or not (it.get('media') or {}).get('coverPath')) and _cover_retry_due(k, r_): cover_due.append(k)  # F516
                if emb_on and (k in hist or k in failed) and k not in emb_done:
                    why_ = ('a change you saved waits for its run', False) if k in emb_pend else \
                        EN.why_not(k, it, emb_done, emb_tries, emb_queue, decisions=emb_dec, journal=EN.journal_file(CONFIG_DIR),
                                   merge_review=emb_mrv, merge_decisions=emb_mdec, waits=emb_waits, data_dir=CONFIG_DIR)  # F548, F549, F1851
                    if why_ is None and _quick['embed'].get(k, 0) < EN.MAX_TRIES: embed_due.append(k)
                    elif why_ is not None and not why_[1]: _quick['embed_wait'].add(k)
                    elif why_ is not None and k in _quick['embed_wait'] and why_[0].startswith('added '):
                        _quick['embed_wait'].discard(k)  # it waited (ASIN / review entry) until it was older than 24 h
                        import logging; logging.getLogger('webui').info(f"Quick mode: {k} not embedded - {why_[0]}")
                fp = file_print(it)
                if not fp: continue
                listed[k] = it
                if k not in prints: add[k] = fp  # first sight: the file the book has now
                elif EN.same_print(prints[k], fp): pass
                elif EN.embed_only_change(k, prints[k], fp, emb_all):  # F633: our embed (only the size), no swap
                    if not deep or not it.get('updatedAt'): add[k] = fp  # else the look below decides and stores the print with the file time
                elif not EN.same_print(_quick['tried'].get(k), fp):
                    # F318 (parallel review round 7): ANOTHER folder behind the entry (ABS handed it to a new import) is no in-place swap - the
                    # full run's moved-item guard decides; a chapter check would compare the new audio with the old book's chapters
                    old_p = (ipaths.get(k) or [None])[0]
                    if old_p and it.get('path') and old_p != it.get('path'): continue
                    changed.append((k, fp))
        except (requests.RequestException, ValueError) as e_:
            _quick_state('listing failed', error=f"{type(e_).__name__}: {e_}"[:200]); return
    keep_, deep_, seen_ = look1140(s, listed, {**prints, **add}, emb_all, 1000, first={c[0] for c in changed}, skip=_quick['tried']) if deep else ({}, [], {})  # F1140
    if save_prints1140(prints, {**add, **keep_}) and deep: looked1140(seen_, listed)
    if deep:
        full_ = dict(deep_); changed = [(k, full_.get(k, fp)) for k, fp in changed if k not in keep_]  # with the file time: a second swap at the same size is another file
        for k, fp in deep_:
            old_p = (ipaths.get(k) or [None])[0]
            if k in {c[0] for c in changed} or k not in hist or EN.same_print(_quick['tried'].get(k), fp) or old_p and listed[k].get('path') and old_p != listed[k].get('path'): continue  # F318
            changed.append((k, fp))
    if embed_due:  # F3612: files on the hard disks wait for 02:00 - 04:00, files on the cache disk for the end of the mover; no run is started and none is counted
        full_ = full_items3612(s, [listed[k]['id'] for k in embed_due if k in listed][:200])
        for k in list(embed_due):
            d_ = full_.get((listed.get(k) or {}).get('id')); p_ = EN.place_why_not3612(k, d_, CONFIG_DIR) if d_ else None
            if p_: EN.note_wait1851(CONFIG_DIR, k); _quick['embed'].pop(k, None)
            if p_ or not d_: embed_due.remove(k)
    if embed_due:  # F1851: somebody listens to a new book (or ABS does not tell): its first embed waits, no run is started and none is counted
        ids_ = EN.listening1795(lambda p: abs_get(s, p, timeout=30).json())
        for k in [k for k in embed_due if EN.heard1795({'id': k.partition('_')[2], **(listed.get(k) or {})}, ids_)]: EN.note_wait1851(CONFIG_DIR, k); embed_due.remove(k); _quick['embed'].pop(k, None)
    again_ = {}
    if emb_on:  # F1795: corrected after the embed - never in the way of the poll
        try: again_ = embed_again_due1795(s, listed, emb_done, emb_tries, emb_queue, emb_dec, emb_pend, emb_mrv, emb_mdec)
        except Exception as e_: import logging; logging.getLogger('webui').warning(f"Quick mode: corrected books not looked at for a new embed ({type(e_).__name__}: {e_})")
        embed_due += [k for k in again_ if k not in embed_due]
    if embed_due and changed:  # F503 (round 51): a swapped file gets its chapter check first - never ABS's old chapters into the new file
        ch_k_ = {c[0] for c in changed}; embed_due = [k for k in embed_due if k not in ch_k_]
    if embed_due and EN.lock_state() == 'present': embed_due = []  # m4b catch-up converts files: next poll
    if embed_due:
        try: embed_due = [] if EN.busy_tasks(abs_get(s, '/api/tasks', timeout=15).json()) else embed_due  # ABS busy: next poll
        except (requests.RequestException, ValueError, AttributeError): embed_due = []
    # F744 (user 2026-12-21: neue E-Books sofort sauber): an e-book item never processed (not in ebook_state.json) - a short e-book run
    new_eb, moved = 0, set()
    if s.get('EBOOK_LIBRARY_IDS') and not s.get('DRY_RUN'):
        try:
            est_ = _load_json(os.path.join(CONFIG_DIR, 'ebook_state.json'), {})
            flt_ = _load_json(os.path.join(CONFIG_DIR, 'ebook_faults.json'), {})  # wrong files (chain order list): never 'new'
            for lib in [l.strip() for l in str(s.get('EBOOK_LIBRARY_IDS') or '').replace(';', ',').split(',') if l.strip()]:
                its_ = abs_get(s, f'/api/libraries/{lib}/items', timeout=60).json().get('results') or []; moved |= moved2391(lib, its_)
                for it in its_:
                    if it.get('id') not in est_ and f"{lib}_{it.get('id')}" not in (flt_ or {}) and 'lock_all' not in ((it.get('media') or {}).get('tags') or []): new_eb += 1
        except (requests.RequestException, ValueError, AttributeError): new_eb, moved = 0, set()
    # F2391: Audiobookshelf is through (the same books as at the last look); a book the run does not get right is not started for more than twice
    still_, _quick['moved'] = bool(moved) and moved == _quick.get('moved'), moved
    n2391_ = _quick['moved_n'] = {b_: n_ for b_, n_ in _quick.get('moved_n', {}).items() if b_ in moved}  # per book: one that stays wrong starts nothing again when other books come and go beside it
    moved = {b_ for b_ in moved if n2391_.get(b_, 0) < 2} if still_ else set()
    new_mg = 0  # F1959: manga volumes the manga step has not seen yet
    if s.get('MANGA_LIBRARY_IDS') and not s.get('DRY_RUN'):
        seen_mg = (_load_json(os.path.join(CONFIG_DIR, 'manga_meta.json'), {}) or {}).get('items') or {}
        for lib in [l.strip() for l in str(s.get('MANGA_LIBRARY_IDS') or '').replace(';', ',').split(',') if l.strip()]:
            if lib in str(s.get('LIBRARY_IDS') or '') or lib in str(s.get('EBOOK_LIBRARY_IDS') or ''): continue
            try: new_mg += sum(it.get('id') not in seen_mg and not it.get('isMissing') for it in abs_get(s, f'/api/libraries/{lib}/items', timeout=60).json().get('results') or [])
            except (requests.RequestException, ValueError, AttributeError): pass
    new_ga, ga_cov = [], []  # F1980: books of the library Graphic Audio the step never looked at
    ga_ = [l.strip() for l in str(s.get('GRAPHIC_AUDIO_LIBRARY_IDS') or '').replace(';', ',').split(',') if l.strip()]
    if ga_ and not s.get('DRY_RUN'):
        try:
            gst_ = _load_json(os.path.join(CONFIG_DIR, 'graphic_audio1970.json'), {}).get('books') or {}
            for lib in ga_:
                its_ = abs_get(s, f'/api/libraries/{lib}/items', timeout=60).json().get('results') or []
                ga_cov += [k for it in its_ if (k := f"{lib}_{it['id']}") and (r_ := (gst_.get(k) or {}).get('cr')) and (r_.get('replace') or not (it.get('media') or {}).get('coverPath')) and _cover_retry_due(k, r_)]  # F2260
                new_ga += [f"{lib}_{it['id']}" for it in its_ if f"{lib}_{it.get('id')}" not in gst_ and not it.get('isMissing') and 'lock_all' not in ((it.get('media') or {}).get('tags') or [])]
        except (requests.RequestException, ValueError, AttributeError): new_ga = []
    _quick_state('checked', new=len(new), changed=len(changed), cover=len(cover_due), embed=len(embed_due), new_ebooks=new_eb + new_mg)
    def _emb_started(res_, keys_):  # embed retries counted per started run (never a run every poll for a book that cannot be embedded)
        if not (isinstance(res_, tuple) and len(res_) > 1 and res_[1]):
            for k_ in (again_.get(k_, k_) for k_ in keys_): _quick['embed'][k_] = _quick['embed'].get(k_, 0) + 1
    if new:
        emb_ = [k for k in embed_due if k not in new][:max(0, int(s.get('BATCH_SIZE') or 300) - len(new))]
        res_n = RUNNER.start('full', trigger='quick', only_items=new[:int(s.get('BATCH_SIZE') or 300)] + emb_, label=f'Quick mode: {len(new)} new book(s)')
        if s.get('DRY_RUN') and not (isinstance(res_n, tuple) and len(res_n) > 1 and res_n[1]): _quick['dry_new'].update(new[:int(s.get('BATCH_SIZE') or 300)])  # F317 / F337: only a started run
        _emb_started(res_n, emb_)
    elif embed_due:
        embed_due = embed_due[:int(s.get('BATCH_SIZE') or 300)]
        _emb_started(RUNNER.start('full', trigger='quick', only_items=embed_due, label=f'Quick mode: metadata into the files of {len(embed_due)} new book(s)'), embed_due)
    elif changed and s.get('MATCH_CHAPTERS') and not s.get('DRY_RUN'):
        # 2026-11-26: the audiobook chain replaces audio files in place (better quality / complete file) - ABS keeps the OLD chapter times;
        # the chapter check lays them on the new file's pauses (once per new file: also when that run finds nothing to change)
        changed = changed[:int(s.get('BATCH_SIZE') or 300)]
        res_ = RUNNER.start('chapters', trigger='quick', only_items=[k for k, _ in changed], label=f'Quick mode: chapters of {len(changed)} replaced audio file(s)')
        if not (isinstance(res_, tuple) and len(res_) > 1 and res_[1]): _quick['tried'].update(changed)  # F223: only when the chapter run really started
    elif cover_due:
        for k in cover_due:
            n_, prev_ = (retry.get(k) or {}).get('n'), _quick['cover'].get(k)
            _quick['cover'][k] = (n_, time.time(), (prev_[2] + 1) if prev_ and prev_[0] == n_ else 1)
        RUNNER.start('full', trigger='quick', only_items=cover_due[:int(s.get('BATCH_SIZE') or 300)], label=f'Quick mode: cover retry for {len(cover_due)} book(s)')
    elif (new_eb or new_mg or moved) and time.time() - _quick.get('eb_t', 0) > 600:  # F744: at most every 10 min (a book the run cannot finish waits)
        _quick['eb_t'] = time.time()
        res_ = RUNNER.start('ebook', trigger='quick', label=f'Quick mode: {new_eb + new_mg} new e-book(s)' if new_eb or new_mg else f'Quick mode: {len(moved)} e-books read again after a move')
        if moved and not (isinstance(res_, tuple) and len(res_) > 1 and res_[1]): n2391_.update({b_: n2391_.get(b_, 0) + 1 for b_ in moved})
    elif new_ga and (set(new_ga) - _quick.get('ga', set()) or len(new_ga) < len(_quick.get('ga', ())) or time.time() - _quick.get('ga_t', 0) > min(600 * 2 ** _quick.get('ga_n', 0), 21600)):  # F1980: a new import at once, the rest of a large wave as well (100 per run); the same books again (a source was away) after 10, 20, 40 min ... 6 h
        _quick['ga_n'] = _quick.get('ga_n', 0) + 1 if set(new_ga) == _quick.get('ga') else 0
        _quick['ga_t'], _quick['ga'] = time.time(), set(new_ga)
        RUNNER.start('graphic', trigger='quick', label=f'Quick mode: {len(new_ga)} new Graphic Audio book(s)')
    elif ga_cov:  # F2260: the waits of the audiobooks; the run takes every book of this library with a failed cover
        for k in ga_cov: n_, prev_ = gst_[k]['cr'].get('n'), _quick['cover'].get(k); _quick['cover'][k] = (n_, time.time(), (prev_[2] + 1) if prev_ and prev_[0] == n_ else 1)
        RUNNER.start('graphic', trigger='quick', label=f'Quick mode: cover retry for {len(ga_cov)} Graphic Audio book(s)')
    elif not s.get('DRY_RUN') and (pr_ := proofs_due2390(listed, hist))[0]:  # F2390: last of all, nothing new waits for it
        keys_ = pr_[0][:int(s.get('BATCH_SIZE') or 300)]; res_ = RUNNER.start('full', trigger='quick', only_items=keys_, label=f'Quick mode: new proof from the recording for {len(keys_)} book(s)')
        if isinstance(res_, tuple) and len(res_) > 1 and res_[1]: _quick['proof_t'] = 0
        else: p_ = os.path.join(CONFIG_DIR, LOOKS2390); _save_json(p_, {**_load_json(p_, {}), **{n: m for n, m in pr_[1].items() if any(k.endswith('_' + n[2:]) for k in keys_)}})


_texts = {'next': 0, 'off': '', 'env': {}, 'open': (None, False)}  # F1290
TEXTS_SLICE = 600


def texts_poll(s):
    """F1290: 02:00-05:00, while nothing else is to do: the files of the old e-books are read in portions of 10 minutes (abs_ratings.py with EBOOK_TEXT_ONLY). Between two portions the quick mode looks for
    new books first; a portion ends by itself within 30 s when a new book arrives, and before the scheduled scan. Nothing starts when the state says that all files are read."""
    import ebook_content as EC
    now, every, day = time.time(), int(s.get('QUICK_MODE_MINUTES') or 0), datetime.now().strftime('%Y-%m-%d')
    if not EC.night() or s.get('DRY_RUN') or not s.get('EBOOK_LIBRARY_IDS') or now < _texts['next'] or _texts['off'] == day or RUNNER.running(): return
    if every > 0 and now - _quick['t'] >= every * 60: return
    if [j for j in _load_json(PENDING_FILE, []) if isinstance(j, dict) and j.get('kind')]: return
    p = os.path.join(CONFIG_DIR, EC.FILE)
    try: sig = (os.path.getmtime(p), os.path.getsize(p), day)
    except OSError: return  # no pass at all yet: the first whole-library run makes the file
    if _texts['open'][0] != sig: _texts['open'] = (sig, EC.open_work(_load_json(p, {})))
    import folder_covers  # F1741: covers that lie in the book folders on the disks
    if not _texts['open'][1] and not (s.get('COVERS_TO_METADATA', True) and __import__('chapter_audio').audio_window_open(datetime.now()) and folder_covers.open_work(_load_json(os.path.join(CONFIG_DIR, folder_covers.FILE), {}))): return
    end = min(now + TEXTS_SLICE, datetime.now().replace(hour=5, minute=0, second=0, microsecond=0).timestamp()); nxt = next_run_time(s)
    if nxt: end = min(end, nxt.timestamp() - 30)
    if end - now < 120: return
    _texts['next'] = now + 60; _texts['env'] = {'EBOOK_TEXT_UNTIL': str(int(end)), 'EBOOK_TEXT_SINCE': str(int(_quick['t'] if every > 0 else now))}
    RUNNER.start('texts', dry_run=False, trigger='schedule', label='E-book files (night)', run_settings={})


def texts_ended(run):
    """The quick mode looks at once; stopped by hand = not again in this night; failed or over at once = a pause of 15 minutes (ABS is away: backup, restart)."""
    _quick['t'] = 0
    if run.get('status') == 'stopped': _texts['off'] = datetime.now().strftime('%Y-%m-%d')
    elif run.get('returncode') or time.time() - datetime.fromisoformat(run['start']).timestamp() < 60: _texts['next'] = time.time() + 900


def _quick_state(outcome, **kw):
    """improvement 2026-12-02 (I12): quick mode said nothing when it did not start a run - 'Unsouled' waited an hour without a trace.
    The last outcome of a due poll (time, busy with which processes / listing error / what was found) -> cache/quick_state.json."""
    try:
        p = os.path.join(CONFIG_DIR, 'cache', 'quick_state.json')
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p + '.tmp', 'w', encoding='utf-8') as f: json.dump({'ts': datetime.now().isoformat(timespec='seconds'), 'outcome': outcome, **kw}, f)
        os.replace(p + '.tmp', p)
    except OSError: pass


# user 2026-12-06 (covers missing after hours of bad internet): retried over a whole day, then daily while the book has no cover at all
_COVER_RETRY_WAIT = {1: 600, 2: 1800, 3: 3600, 4: 2 * 3600, 5: 4 * 3600, 6: 8 * 3600, 7: 8 * 3600}
_COVER_RETRY_DAILY = 24 * 3600  # n >= 8: once a day (only books without a cover - a replacement retry ends after 24 h, F518)


def _cover_retry_due(k, r):
    """A failed cover download (abs_ratings.py, cover_retry.json) is due for its retry - once per failed try (a run that ends before the
    cover step does not loop every few minutes)."""
    try: n, ts = int(r.get('n') or 0), datetime.fromisoformat(r['ts'])
    except (KeyError, TypeError, ValueError, AttributeError): return False
    if n not in _COVER_RETRY_WAIT and (r.get('replace') or n < 1): return False  # F556: a missing cover keeps its daily retry
    # F160: a retry run that ended BEFORE the cover step (ABS listing / Audible down) left 'n' as it was - that try was never repeated.
    # Same n again after the next wait step, at most 3 starts per n (a book that never reaches the cover step does not loop for ever)
    prev = _quick['cover'].get(k)
    if prev and prev[0] == n and (prev[2] >= 3 or time.time() - prev[1] < _COVER_RETRY_WAIT.get(n + 1, 6 * 3600)): return False
    return (datetime.now(timezone.utc) - ts).total_seconds() >= _COVER_RETRY_WAIT.get(n, _COVER_RETRY_DAILY)


_last_cleanup = {'t': 0}
def cleanup_logs(s):
    if time.time() - _last_cleanup['t'] < 3600: return
    _last_cleanup['t'] = time.time()
    limit = time.time() - int(s.get('LOG_RETENTION_DAYS') or 30) * 86400
    # logs, planned changes of old test runs and the helper files of web UI actions (selections, undo lists). The journal
    # (changes.jsonl) and the cover backups stay: undo needs them.
    for d, pat in ((LOG_DIR, r'.*\.log$'), (REPORT_DIR, r'(planned_changes_.*\.jsonl|apply_select_.*\.json|undo_ids_.*\.json)$')):
        try:
            for name in os.listdir(d):
                p = os.path.join(d, name)
                if re.match(pat, name) and name != 'debug_latest.log' and os.path.getmtime(p) < limit: os.remove(p)
        except OSError: pass
    import shutil  # old per-run debug folders of the first script version (debug_logs/<date>_<asin>/)
    dd = os.path.join(CONFIG_DIR, 'debug_logs')
    try:
        for name in os.listdir(dd):
            p = os.path.join(dd, name)
            if os.path.isdir(p) and os.path.getmtime(p) < limit: shutil.rmtree(p, ignore_errors=True)
    except OSError: pass


def start_scheduler():
    threading.Thread(target=scheduler_loop, daemon=True).start()
    threading.Thread(target=GR_BG.loop, daemon=True).start()


# ---------------------------------------------------------------- data readers
_SEARCH_CACHE = {'sig': None, 'rows': []}


def search_rows():
    """improvement 2026-12-02 (I18): (key, {title, author, asin, id}) of every result, cached on results.json's size + mtime."""
    p = os.path.join(CONFIG_DIR, 'results.json')
    try: st = os.stat(p); sig = (st.st_size, st.st_mtime_ns)
    except OSError: sig = None
    if sig is None or sig != _SEARCH_CACHE['sig']:
        _SEARCH_CACHE['rows'] = [(k, {'title': r.get('title'), 'author': r.get('author'), 'asin': r.get('asin'), 'id': r.get('id')})
                                 for k, r in results().items() if isinstance(r, dict)]
        _SEARCH_CACHE['sig'] = sig
    return _SEARCH_CACHE['rows']


def results():
    """results.json (10+ MB). improvement 2026-12-01 (I2): read once per page view - the dashboard read it 5 times (0.7 s of 0.9 s)."""
    try:
        from flask import g, has_request_context
        if has_request_context():
            if '_results' not in g: g._results = _load_json(os.path.join(CONFIG_DIR, 'results.json'), {})
            return g._results
    except ImportError: pass
    return _load_json(os.path.join(CONFIG_DIR, 'results.json'), {})
def overrides(): return _load_json(os.path.join(CONFIG_DIR, 'overrides.json'), {})
def merges(): return _load_json(os.path.join(CONFIG_DIR, 'merges.json'), {})
def review(): return _load_json(os.path.join(CONFIG_DIR, 'merge_review.json'), {'series': [], 'authors': []})
def decisions(): return _load_json(os.path.join(CONFIG_DIR, 'merge_decisions.json'), {})


def add_user_drop(key, field, value):
    """F128: a genre / tag you removed on the review list - abs_ratings never adds it to this book again (user_drops.json)."""
    from abs_series import genre_key
    path = os.path.join(CONFIG_DIR, 'user_drops.json')
    with _lock:
        d = _load_json(path, {})
        if not isinstance(d, dict): d = {}
        e = d.setdefault(key, {}); lst = e.setdefault(field, [])
        v = genre_key(value) if field == 'genres' else str(value)
        if v.lower() not in {str(x).lower() for x in lst}: lst.append(v)
        _save_json(path, d)
FIELD_LABELS = {'asin': 'ASIN', 'cover': 'Cover', 'series': 'Series', 'narrators': 'Narrators', 'description': 'Description', 'authors': 'Author',
                'genres': 'Genres', 'publisher': 'Publisher', 'year': 'Year', 'isbn': 'ISBN', 'language': 'Language', 'ratings': 'Ratings'}

def coverage():
    """Share of books that HAVE each field, from library_report.json (written by the series/report task). [(label, have, total, percent, missing titles)]"""
    rep = _load_json(os.path.join(REPORT_DIR, 'library_report.json'), {})
    total = rep.get('books')
    if isinstance(total, (list, dict)): total = len(total)
    total = int(total or 0); rows = []
    by_title = {}
    for k_, r_ in results().items(): by_title.setdefault((r_.get('title') or '').strip(), k_)
    linked = lambda titles: [(t, by_title.get((t or '').strip())) for t in sorted(titles)]  # (title, book key) - the status page links them
    for k, titles in (rep.get('missing') or {}).items():
        have = max(total - len(titles), 0)
        rows.append((FIELD_LABELS.get(k, k), have, total, round(100 * have / total, 1) if total else 0, linked(titles)[:300]))
    # every metadata field the tool works on; a field the last report does not know yet is shown as 'after the next scan'
    have_keys = set((rep.get('missing') or {}).keys())
    for k in ('asin', 'title', 'subtitle', 'authors', 'narrators', 'series', 'genres', 'publisher', 'year', 'isbn', 'language', 'description', 'cover'):
        if k not in have_keys and k not in ('title', 'subtitle'): rows.append((FIELD_LABELS.get(k, k), None, total, None, []))
    # ratings per source from the last check of every book (results.json)
    res = results(); n = len(res)
    for k_, page in _load_json(os.path.join(CONFIG_DIR, 'goodreads_cache.json'), {}).items():  # pages the Goodreads mode found
        if k_ in res and page and not res[k_].get('goodreads'): res[k_]['goodreads'] = page  # (older scans dropped them here)
    if n:
        for label, pred in (('Audible ratings', lambda r: r.get('status') == 'ok'), ('Goodreads ratings', lambda r: bool(r.get('goodreads'))),
                            ('Hardcover', lambda r: bool(r.get('hardcover')))):
            miss = sorted(((r.get('title') or '?'), k_) for k_, r in res.items() if not pred(r))
            rows.append((label, n - len(miss), n, round(100 * (n - len(miss)) / n, 1), miss[:300]))
    rows.sort(key=lambda r: (r[3] is None, r[3] or 0))
    try: _coverage_trend(rows, rep.get('generated', '') or datetime.now().strftime('%Y-%m-%d'))
    except (OSError, RuntimeError): pass  # F144: the trend is a nicety - a file F134 refuses must never break the status page
    return rows, rep.get('generated', '')


AUTHOR_WHY = (('empty', 'The proven sources have none'), ('unusable', 'Found, but not usable (too small, a logo, too short)'), ('namesake', 'Could be another person of the same name'), ('no_record', 'No source knows the author by your books'),
              ('hand', 'Refused by hand'), ('no_answer', 'A source did not answer, asked again tomorrow'), ('waiting', 'Not looked at yet'))


def author_status():
    """F1671: photos and biographies of the authors for the coverage card, from the tool's own file (written by every run); no request to ABS. None = no run has counted yet."""
    d = _load_json(os.path.join(CONFIG_DIR, 'author_meta_totals.json'), {})
    libs = [v for v in ((d.get('libs') or {}) if isinstance(d, dict) else {}).values() if isinstance(v, dict)]
    s = {k: sum(int(v.get(k) or 0) for v in libs) for k in ('n', 'photo', 'bio', 'both')}
    if not s['n']: return None
    w = lambda f, k: int(((d.get('why') or {}).get(f) or {}).get(k) or 0)
    return {**s, 'ts': datetime.fromtimestamp(d.get('t') or 0).strftime('%Y-%m-%d %H:%M'), 'on': bool(load_settings().get('AUTHOR_META')),
            'rows': [(lab, s[k], round(100 * s[k] / s['n'], 1)) for lab, k in (('Photo', 'photo'), ('Biography', 'bio'), ('Both', 'both'))],
            'why': [(lab, w('photo', k), w('biography', k)) for k, lab in AUTHOR_WHY if w('photo', k) or w('biography', k)]}


def _coverage_trend(rows, stamp):
    """Keep one coverage snapshot per report/day in coverage_history.json (for the trend on the status page)."""
    path = os.path.join(CONFIG_DIR, 'coverage_history.json')
    hist = _load_json(path, [])
    snap = {'ts': stamp, 'pct': {r[0]: r[3] for r in rows if r[3] is not None}}
    if not hist or hist[-1].get('ts') != stamp:
        hist.append(snap); _save_json(path, hist[-120:])
    elif hist[-1].get('pct') != snap['pct']:
        hist[-1] = snap; _save_json(path, hist[-120:])


HEALTH_LABELS = {'no_asin': 'Without ASIN', 'shared_asin': 'Duplicate ASIN', 'wrong_store': 'ASIN from another store',
                 'non_latin_series': 'Foreign series name', 'junk_number': 'Series number used 3+ times',
                 'folder_conflict': 'Folder names another volume', 'case_variants': 'Series spelled differently'}

def health():
    """Library checks of the last report (abs_series.library_health): [(key, label, entries)], worst first."""
    h = (_load_json(os.path.join(REPORT_DIR, 'library_report.json'), {}) or {}).get('health')
    if h is None: return None
    return [(k, HEALTH_LABELS[k], h.get(k) or []) for k in HEALTH_LABELS]

def coverage_trend():
    return _load_json(os.path.join(CONFIG_DIR, 'coverage_history.json'), [])

def api_status():
    """Hardcover daily limit / Goodreads state from the newest run logs, cache sizes, open review items."""
    st = {'hc_left': None, 'hc_when': '', 'gr': 'unknown', 'caches': {}, 'queue': len(open_queue())}
    # code loop 2026-12-01 (F155): 'newest' by NAME mixed the name schemes ('run_goodreads-...' > 'run_f131-...' > 'run_20261201-...') -
    # the status could come from an old or a test run. Newest = last modified
    def _mt(f):
        try: return os.path.getmtime(os.path.join(LOG_DIR, f))
        except OSError: return 0
    try:
        logs = sorted((f for f in os.listdir(LOG_DIR) if f.startswith('run_') and f.endswith('.log')), key=_mt, reverse=True)
    except OSError: logs = []
    for f in logs[:8]:
        try: txt = open(os.path.join(LOG_DIR, f), encoding='utf-8', errors='replace').read()
        except OSError: continue
        if st['hc_left'] is None and (m := re.findall(r'daily limit left: (\d+)', txt)):
            st['hc_left'], st['hc_when'] = int(m[-1]), f[4:23].replace('_', ' ')
            st['hc_reset'] = (re.findall(r'limit reset: ([^)]+)\)', txt) or [''])[-1]
        if st['gr'] == 'unknown' and 'Goodreads' in txt:
            st['gr'] = 'blocked (last scan)' if re.search(r'Bot challenge|still blocks|blocks requests', txt) else 'ok (last scan)'
        if st['hc_left'] is not None and st['gr'] != 'unknown': break
    s = load_settings(); st['hc_limit'] = 50000 if s.get('HARDCOVER_PAID') and (datetime.now(timezone.utc).strftime('%Y-%m-%d') < '2027-01-18' or (st['hc_left'] or 0) > 5000) else 5000  # F2285
    u = _load_json(os.path.join(CONFIG_DIR, 'hardcover_usage.json'), {})
    st['hc_used'] = u.get('requests', 0) if u.get('day') == datetime.now(timezone.utc).strftime('%Y-%m-%d') else 0  # own budget, UTC day
    for name, label in (('hardcover_cache.json', 'Hardcover IDs'), ('goodreads_cache.json', 'Goodreads pages'), ('audible_series.json', 'Audible series'),
                        ('audible_authors.json', 'Audible authors'), ('rating_history.json', 'Rating history')):
        d = _load_json(os.path.join(CONFIG_DIR, name), {})
        st['caches'][label] = len(d)
    return st

def review_queue():
    q = _load_json(os.path.join(CONFIG_DIR, 'review_queue.json'), [])
    return q if isinstance(q, list) else []
def queue_decisions(): return _load_json(os.path.join(CONFIG_DIR, 'review_decisions.json'), {})


def auto_closed(days=7, limit=60):
    """F698: review entries the run closed by itself in the last days (re-validation: resolved / merged / accepted), newest first."""
    cut = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat(timespec='seconds')
    out = [x for x in review_queue() if isinstance(x, dict) and x.get('closed_by') == 'revalidate698' and (x.get('status') == 'noted' or str(x.get('closed_ts') or '') >= cut)]  # F1120: a noted one is not solved, it stays to be seen here
    return sorted(out, key=lambda x: str(x.get('closed_ts') or ''), reverse=True)[:limit]
def queue_id(x): return f"{x.get('kind')}|{x.get('key')}|{x.get('candidate')}"
_NAME_SUFFIX_RE = re.compile(r'(?i)(jr|sr|ii|iii|iv|ph\.?\s?d|m\.?\s?d)\.?')


def review_authors(x, field='authors'):
    """F511 (review 2026-12-06): the author list of an 'authors' review entry - ctx['authors'] (stored by abs_ratings.py since F511), else
    the candidate split on commas; a bare suffix (Jr., Sr., II, III, IV, PhD, MD) belongs to the name before it ('Robert Downey, Jr.' made 2 authors)."""
    lst = (x.get('ctx') or {}).get(field)  # field: also the 'narrators' of F1280
    if isinstance(lst, list) and lst and all(isinstance(n, str) for n in lst) and any(n.strip() for n in lst):
        return [n.strip() for n in lst if n.strip()]
    out = []
    for n in str(x.get('candidate') or '').split(','):
        n = n.strip()
        if not n: continue
        if out and _NAME_SUFFIX_RE.fullmatch(n): out[-1] += ', ' + n
        else: out.append(n)
    return out
def open_queue():
    """Uncertain automatic decisions (ASIN / ISBN / title proposals) that wait for the user; decided ones are hidden."""
    d = queue_decisions()
    # ISBN entries WITHOUT a replacement are no decision (older runs put them here; they live in reports/missing_isbn.json now)
    return [dict(x, id=queue_id(x)) for x in review_queue() if queue_id(x) not in d and x.get('status', 'open') == 'open'
            and not (x.get('kind') == 'isbn' and 'no verified replacement' in (x.get('reason') or ''))]


def redownload_list(): return _load_json(os.path.join(CONFIG_DIR, 'redownload.json'), {})
def redownload_status(): return _load_json(os.path.join(CONFIG_DIR, 'redownload_status.json'), {})
CHAIN_GAVE_UP = ('no_asin', 'given_up', 'failed')  # F1118 (user 2026-12-23: the list only holds what you can decide): 'skipped' and 'not_better' = the chain goes on looking
# F296: "no_asin" = the chain cannot check it; a "replaced" file whose order was updated afterwards is shown too (stale_)


FILE_KINDS1118 = ('chapters', 'incomplete', 'too_long', 'wrong_file')  # another file solves it


CHAIN_DONE1120_S = 2 * 86400  # a file swapped that long ago was checked since (the runs look at every replaced file)


def chain_dead1120(order, c):
    """F1120: nobody works on this order. c = the chain's status. 'replaced' = the chain is through with it for good (auto_import.sh, repair_sync): the order
    updated after the swap (F296, The Runes of the Earth) or still there two days later = the new file is bad, too."""
    if c.get('status') in CHAIN_GAVE_UP: return True
    if c.get('status') != 'replaced': return False
    t = c.get('ts')
    if not isinstance(t, (int, float)): return str(order.get('updated') or '') > str(t or '')
    return str(order.get('updated') or '') > datetime.fromtimestamp(t).strftime('%Y-%m-%d %H:%M') or time.time() - t > CHAIN_DONE1120_S


def whole1120(order, c):
    """F1120: the chain has read the whole text in the file - nobody has to do anything. F1360: its answer stays for good with the length of that file ('dur', s); an order for a file of
    another length (0.5 %, and the order knows whole minutes only) is work again."""
    if c.get('status') != 'complete' or order.get('kind') not in ('incomplete', 'too_long'): return False
    d, m = c.get('dur'), order.get('duration_min')
    return not (isinstance(d, (int, float)) and isinstance(m, (int, float)) and d > 0 and m > 0) or abs(d / 60 - m) <= 0.005 * d / 60 + 0.5


def chain_split(queue):
    """user 2026-11-26 ('as little as possible on the review list'): books whose FILE is the problem are the audiobook chain's job (redownload).
    Returns (queue without them, [books the chain works on], [books the chain could not improve]) - the last ones stay for the user."""
    rd, stt = redownload_list(), redownload_status()
    if not isinstance(rd, dict): rd = {}
    if not isinstance(stt, dict): stt = {}
    busy, gave_up, whole_ = [], [], set()
    for k, v in sorted(rd.items(), key=lambda kv: str(kv[1].get('title') or '').lower()):
        c_ = dict(stt.get(k) or {})
        if isinstance(c_.get('ts'), (int, float)):  # the chain writes epoch seconds
            c_['ts'] = datetime.fromtimestamp(c_['ts']).strftime('%Y-%m-%d %H:%M')
        e = dict(v, key=k, chain=c_)
        if whole1120(v, c_): whole_.add(k); continue
        # F296 (parallel review round 6): 'replaced' with an order updated AFTER the swap = the file is still bad - nobody works on it
        (gave_up if chain_dead1120(v, stt.get(k) or {}) else busy).append(e)
    # F355 (parallel review round 12): a book you discarded ('incomplete' / 'chapters' rejected) is no 'chain found nothing better' card, and a
    # book on the card is not counted a second time from the queue (badge 34 for 30 books)
    rej_ = {k_.split('|')[1] for k_, v_ in queue_decisions().items() if isinstance(v_, dict) and v_.get('action') == 'reject'
            and k_.split('|')[0] in ('chapters', 'incomplete') and k_.count('|') >= 2}
    gave_up = [e for e in gave_up if e['key'] not in rej_]
    # F1118: an order that lives only in the review list ('content in the file twice', the wrong file): the chain has it too (review.json), nothing for you
    exp_ = _load_json(os.path.join(CONFIG_DIR, 'review.json'), {}); exp_ = exp_ if isinstance(exp_, dict) else {}
    known_ = {e['key'] for e in busy + gave_up} | rej_ | whole_
    for k, v in sorted(((k, v) for k, v in exp_.items() if isinstance(v, dict) and v.get('fix') == 'download' and k not in known_), key=lambda kv: str(kv[1].get('title') or '').lower()):
        dead_, eb_ = chain_dead1120(v, stt.get(k) or {}), v.get('media') == 'ebook'
        if eb_ != dead_ or not eb_ and not any(x.get('key') == k and x.get('kind') in FILE_KINDS1118 for x in queue): continue
        c_ = dict(stt.get(k) or {})
        if whole1120(v, c_): whole_.add(k); continue
        if isinstance(c_.get('ts'), (int, float)): c_['ts'] = datetime.fromtimestamp(c_['ts']).strftime('%Y-%m-%d %H:%M')
        (gave_up if dead_ else busy).append(dict(v, key=k, chain=c_))  # F1120: an e-book order nobody could fulfil ('failed') is shown, too; an audiobook's dead order has its own entry on the list
    hidden = {e['key'] for e in busy}  # F356: gave-up books stay on the list too - their entries carry the discard button (the card has none)
    return [x for x in queue if not (x.get('kind') in FILE_KINDS1118 and x.get('key') in hidden or x.get('kind') in ('incomplete', 'too_long') and x.get('key') in whole_)], busy, gave_up


def new_books():
    """F900: the figures of new_books.json; a missing or damaged file is an empty one."""
    try: return NB.summary(_load_json(os.path.join(CONFIG_DIR, NB.FILE), {}))
    except Exception as e:
        import logging; logging.getLogger('webui').warning(f"{NB.FILE} not readable ({type(e).__name__}: {e})"); return NB.summary({})


def isbn_report(): return _load_json(os.path.join(REPORT_DIR, 'missing_isbn.json'), [])
def reopen_failed_review(args):
    """F329 (parallel review round 7): the review list saves 'accept' BEFORE the apply job - a failed apply (ABS busy: rc 1, listing failed:
    rc 3) lost the change for good (the script never raises a decided entry again). Entries of this apply that were not journaled reopen."""
    rid = next((args[i + 1] for i, a in enumerate(args[:-1]) if a == '--run'), '')
    if not rid.startswith('review-'): return 0
    try:
        plan = _json_lines(os.path.join(REPORT_DIR, f'planned_changes_{rid}.jsonl'), missing=None)  # F543 (round 78): a torn line is skipped
    except OSError: return 0
    if plan is None: return 0
    done = set()
    try:
        with open(os.path.join(CONFIG_DIR, 'changes.jsonl'), encoding='utf-8', errors='replace') as f:  # F543
            for l in f:
                if rid in l:
                    try: e = json.loads(l)
                    except ValueError: continue
                    if not isinstance(e, dict): continue  # F540 (round 76): a torn line ('5', 'null') gave HTTP 500
                    if 'applied:' + rid in sources357(e): done.add((e.get('key'), e.get('field')))
    except OSError: return 0
    # F337: only books whose write FAILED (rc 1 also comes with conflicts - an entry you changed by hand meanwhile must not come back);
    # no file (rc 3: the listing failed, nothing was applied) = every unjournaled entry
    try:
        with open(os.path.join(REPORT_DIR, f'planned_changes_{rid}.failed.json'), encoding='utf-8') as f: failed_ = set(json.load(f))
    except (OSError, ValueError): failed_ = None
    back = [p['qid'] for p in plan if p.get('qid') and (p.get('key'), p.get('field')) not in done and (failed_ is None or p.get('key') in failed_)]
    mids_ = [p['mid'] for p in plan if p.get('mid') and (p.get('key'), p.get('field')) not in done and (failed_ is None or p.get('key') in failed_)]
    if mids_:  # F355: 'remove from series' (merge_decisions.json 'removed') comes back on the list too
        with _lock:
            d_ = decisions()
            for m_ in mids_: d_.pop(m_, None)
            _save_json(os.path.join(CONFIG_DIR, 'merge_decisions.json'), d_)
    if back:
        with _lock:
            d = queue_decisions()
            for q in back: d.pop(q, None)
            _save_json(os.path.join(CONFIG_DIR, 'review_decisions.json'), d)
    return len(back)


def set_queue_decision(qid, action):
    with _lock:
        d = queue_decisions(); d[qid] = {'action': action, 'ts': datetime.now().isoformat(timespec='seconds')}
        _save_json(os.path.join(CONFIG_DIR, 'review_decisions.json'), d)
def history_count(): return len(_load_json(os.path.join(CONFIG_DIR, 'rating_history.json'), {}))


def save_override(key, data):
    with _lock:
        o = overrides(); cur = o.get(key, {})
        cur.update({k: v for k, v in data.items() if v is not None})
        for k in [k for k, v in cur.items() if v in ('', False)]: cur.pop(k)
        if cur: o[key] = cur
        else: o.pop(key, None)
        _save_json(os.path.join(CONFIG_DIR, 'overrides.json'), o)


def set_decision(mid, action, **extra):
    with _lock:
        d = decisions(); d[mid] = {'action': action, 'ts': datetime.now().isoformat(timespec='seconds'), **extra}
        _save_json(os.path.join(CONFIG_DIR, 'merge_decisions.json'), d)
        if action in ('keep', 'undone', 'merge', 'removed'):  # drop from the review list right away
            rv = review()
            for k in ('series', 'authors', 'other', 'outliers'): rv[k] = [x for x in rv.get(k, []) if x.get('id') != mid]
            _save_json(os.path.join(CONFIG_DIR, 'merge_review.json'), rv)


def drop_review_entry(section, key):
    """F193: one entry of a review section (by book key) off merge_review.json right away."""
    with _lock:
        rv = review()
        if isinstance(rv.get(section), list):
            n_ = len(rv[section]); rv[section] = [x for x in rv[section] if x.get('key') != key]
            if len(rv[section]) != n_: _save_json(os.path.join(CONFIG_DIR, 'merge_review.json'), rv)


def remove_alias(lib, member):
    path = os.path.join(CONFIG_DIR, 'series_aliases.json')
    with _lock:
        a = _load_json(path, {})
        if a.get(lib, {}).pop(member, None) is not None: _save_json(path, a)


def _json_lines(path, missing=()):
    """code loop 2026-12-01 (F153): the dicts of a .jsonl file - a broken line is skipped (it used to empty the whole result).
    F543 (round 78): errors='replace' - a line cut inside a multi-byte char raised UnicodeDecodeError. missing: returned when unreadable."""
    out = []
    try:
        with open(path, encoding='utf-8', errors='replace') as f:
            for l in f:
                if not l.strip(): continue
                try: e = json.loads(l)
                except ValueError: continue
                if not isinstance(e, dict): continue  # F540 (round 76): a torn line ('5', 'null') gave HTTP 500
                if isinstance(e, dict): out.append(e)
    except OSError: return [] if missing == () else missing
    return out


def _undone_ids():
    return {e.get('id') for e in _json_lines(os.path.join(CONFIG_DIR, 'undone.jsonl'))}


def entry_id(e): return f"{e.get('run')}|{e.get('item')}|{e.get('field')}|{e.get('ts')}"  # same id as abs_undo.py


_HISTORY_CACHE = {'sig': None, 'out': None}


def _file_sig(*paths):
    out = []
    for p in paths:
        try: st = os.stat(p); out.append((st.st_size, st.st_mtime_ns))
        except OSError: out.append(None)
    return tuple(out)


def history():
    """Applied changes (changes.jsonl) grouped by run, newest first: [{run, start, end, changes, books, undone, fields{field: n}}].
    improvement 2026-12-01 (I3): kept while changes.jsonl and undone.jsonl are unchanged (70 000 lines, 1.2 s per page view)."""
    sig = _file_sig(os.path.join(CONFIG_DIR, 'changes.jsonl'), os.path.join(CONFIG_DIR, 'undone.jsonl'))
    with _lock:
        if _HISTORY_CACHE['sig'] == sig and _HISTORY_CACHE['out'] is not None: return [dict(r, fields=dict(r['fields'])) for r in _HISTORY_CACHE['out']]
    out = _history_read()
    with _lock: _HISTORY_CACHE.update(sig=sig, out=out)
    return [dict(r, fields=dict(r['fields'])) for r in out]


def _history_read():
    undone, runs = _undone_ids(), {}
    try:
        with open(os.path.join(CONFIG_DIR, 'changes.jsonl'), encoding='utf-8', errors='replace') as f:  # F543 (round 78)
            for l in f:
                try: e = json.loads(l)
                except ValueError: continue
                if not isinstance(e, dict): continue  # F540 (round 76): a torn line ('5', 'null') gave HTTP 500
                r = runs.setdefault(e.get('run'), {'run': e.get('run'), 'start': e.get('ts'), 'end': e.get('ts'), 'changes': 0, 'books': set(), 'undone': 0, 'fields': {}})
                r['changes'] += 1; r['books'].add(e.get('item')); r['undone'] += entry_id(e) in undone
                r['fields'][e.get('field')] = r['fields'].get(e.get('field'), 0) + 1
                r['start'], r['end'] = min(r['start'] or '', e.get('ts') or ''), max(r['end'] or '', e.get('ts') or '')
    except OSError: pass
    out = sorted(runs.values(), key=lambda r: r['start'] or '', reverse=True)
    for r in out: r['books'] = len(r['books'])
    return out


def history_entries(run_id, q='', field=''):
    """Applied changes of one run with undo state, optionally filtered by book title and field."""
    undone, out = _undone_ids(), []
    idx_ = _journal_lines('run', run_id)  # I17
    lines_ = None
    if idx_ is None:
        lines_ = []
        try:
            for l in open(os.path.join(CONFIG_DIR, 'changes.jsonl'), encoding='utf-8', errors='replace'):  # F543 (round 78)
                if f'"run": "{run_id}"' not in l: continue
                try: e_ = json.loads(l)
                except ValueError: continue  # F540: one torn line no longer empties the whole list
                if isinstance(e_, dict): lines_.append(e_)
        except OSError: lines_ = []
    try:
        for e in (idx_ if idx_ is not None else lines_):
                if e.get('run') != run_id: continue
                if q and q.lower() not in (e.get('title') or '').lower(): continue
                if field and e.get('field') != field: continue
                e['undone'] = entry_id(e) in undone
                out.append(e)
    except OSError: pass
    return out


def sources357(e):
    """F3592: every source of a journal entry: one that holds the whole way of a value names all its steps."""
    return [str(x.get('source') or '') for x in [e, *(e.get('chain') if isinstance(e.get('chain'), list) else ())] if isinstance(x, dict)]


def history_search(q='', field='', source='', since='', until='', limit=500):
    """Applied changes across all scans (newest first): filter by book title, field, source (script, review list, manual ...) and date."""
    undone, out = _undone_ids(), []
    try:
        with open(os.path.join(CONFIG_DIR, 'changes.jsonl'), encoding='utf-8', errors='replace') as f: lines = f.readlines()  # F543 (round 78)
    except OSError: return [], 0
    total = 0
    for l in reversed(lines):
        try: e = json.loads(l)
        except ValueError: continue
        if not isinstance(e, dict): continue  # F540 (round 76): a torn line ('5', 'null') gave HTTP 500
        if e.get('dry_run'): continue
        if q and q.lower() not in (e.get('title') or '').lower(): continue
        if field and e.get('field') != field: continue
        srcs = sources357(e)
        if source == 'script' and any(s_.startswith(('applied:', 'review', 'manual', 'series_page')) for s_ in srcs): continue
        if source == 'you' and not any(s_.startswith(('applied:', 'manual', 'series_page')) or s_ == 'review_list' for s_ in srcs): continue
        d = str(e.get('ts') or '')[:10]
        if since and d < since: continue
        if until and d > until: continue
        total += 1
        if len(out) < limit: e['undone'] = entry_id(e) in undone; out.append(e)
    return out, total


_JIDX = {'size': 0, 'ino': None, 'key': {}, 'run': {}}
_JIDX_LOCK = threading.Lock()


def _journal_index():
    """improvement 2026-12-02 (I17): byte offsets of the journal lines per book key and per run - the book / run pages read only those
    lines instead of the whole 105 MB journal (110 ms per view). The journal only grows: new lines are added incrementally."""
    p = os.path.join(CONFIG_DIR, 'changes.jsonl')
    try: st = os.stat(p)
    except OSError: return None
    with _JIDX_LOCK:
        if _JIDX['ino'] != st.st_ino or st.st_size < _JIDX['size']: _JIDX.update(size=0, ino=st.st_ino, key={}, run={})
        if st.st_size > _JIDX['size']:
            with open(p, 'rb') as f:
                f.seek(_JIDX['size']); off = _JIDX['size']
                for l in f:
                    if not l.endswith(b'\n'): break  # a line still being written: next time
                    for fld, d in ((b'"key": "', _JIDX['key']), (b'"run": "', _JIDX['run'])):
                        i = l.find(fld)
                        if i >= 0:
                            j = l.find(b'"', i + len(fld))
                            if j > 0: d.setdefault(l[i + len(fld):j].decode('utf-8', 'replace'), []).append(off)
                    off += len(l)
                _JIDX['size'] = off
        return _JIDX


def _journal_lines(kind, value):
    """The journal lines (parsed) of one book key / run via the index; None when there is no index."""
    idx = _journal_index()
    if idx is None: return None
    offs = list(idx[kind].get(value) or [])
    out = []
    if offs:
        try:
            with open(os.path.join(CONFIG_DIR, 'changes.jsonl'), 'rb') as f:
                for o in offs:
                    f.seek(o)
                    try: e_ = json.loads(f.readline().decode('utf-8'))
                    except ValueError: continue
                    if isinstance(e_, dict): out.append(e_)  # F543 (round 78): a non-dict line gave AttributeError in the callers
        except OSError: return None
    return out


def book_changes(key, limit=200):
    """All journal entries of one book: applied changes (changes.jsonl, with undo state) + the newest planned-changes file."""
    out, undone = [], _undone_ids()  # F153
    # F221 (parallel review round 2): newest BY NAME picked review/series/book apply files over the last test run (like F155)
    planned = sorted((p_ for p_ in glob.glob(os.path.join(REPORT_DIR, 'planned_changes_*.jsonl')) if re.fullmatch(r'planned_changes_\d{8}-\d{6}\.jsonl', os.path.basename(p_))), key=os.path.getmtime)[-1:]
    idx_ = _journal_lines('key', key)  # I17
    if idx_ is not None:
        for e in idx_:
            if e.get('key') != key: continue
            e['undone'] = f"{e.get('run')}|{e.get('item')}|{e.get('field')}|{e.get('ts')}" in undone
            out.append(e)
    for path in ([] if idx_ is not None else [os.path.join(CONFIG_DIR, 'changes.jsonl')]) + planned:
        try:
            with open(path, encoding='utf-8', errors='replace') as f:  # F543 (round 78)
                for l in f:
                    if key not in l: continue
                    try: e = json.loads(l)
                    except ValueError: continue
                    if not isinstance(e, dict): continue  # F540 (round 76): a torn line ('5', 'null') gave HTTP 500
                    if e.get('key') != key: continue
                    e['undone'] = f"{e.get('run')}|{e.get('item')}|{e.get('field')}|{e.get('ts')}" in undone
                    out.append(e)
        except OSError: pass
    return sorted(out, key=lambda e: e.get('ts') or '', reverse=True)[:limit]


def run_changes(run_id):
    """All journal entries of one run (applied or planned)."""
    out = []
    for path in (os.path.join(CONFIG_DIR, 'changes.jsonl'), os.path.join(REPORT_DIR, f'planned_changes_{run_id}.jsonl')):
        try:
            with open(path, encoding='utf-8', errors='replace') as f:  # F543 (round 78)
                for l in f:
                    if f'"run": "{run_id}"' in l:
                        try: e_ = json.loads(l)
                        except ValueError: continue
                        if isinstance(e_, dict): out.append(e_)  # F543
        except OSError: pass
    return out


def log_files():
    files = []
    for d, kind in ((LOG_DIR, 'log'), (REPORT_DIR, 'report')):
        try:
            for name in os.listdir(d):
                if kind == 'report' and not (name.startswith('planned_changes_') or name.startswith('library_report')): continue
                p = os.path.join(d, name)
                st = os.stat(p)
                files.append({'name': name, 'dir': kind, 'size': st.st_size, 'mtime': datetime.fromtimestamp(st.st_mtime)})
        except OSError: pass
    return sorted(files, key=lambda x: x['mtime'], reverse=True)


def safe_path(kind, name):
    base = LOG_DIR if kind == 'log' else REPORT_DIR
    p = os.path.realpath(os.path.join(base, name))
    return p if p.startswith(os.path.realpath(base) + os.sep) and os.path.isfile(p) else None


RE_PROG = re.compile(r'\((\d+)/(\d+)\) \[ETA: ([^\]]*)\] (.+?) \[ASIN: ([^\]]*)\]')
_prog_cache = {}

_PROG_PATS = {'audible_found': r'📊 Audible result: rated', 'audible_unrated': r'📊 Audible result: unrated', 'no_audible': r'📊 Audible result: none', 'hardcover': r'✅ Hardcover via',
              'goodreads': r'✅ Goodreads via|Found via cached URL', 'new_asin': r'NEW ASIN', 'reviews': r'added to the review list|review list\)',
              'errors': r' - (?:ERROR|WARNING) - .*(?:Error|Traceback)', 'titles': r'-> Title: ', 'series': r'-> Series: ',
              'covers': r'Cover (?:replaced|added|set)', 'merges': r'🔗 MERGE'}
_RE_PROG_TS = re.compile(r'^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d),\d+ - INFO - \((\d+)/\d+\) \[ETA', re.M)
_prog_state = {}
_PROG_LOCK = threading.Lock()  # F196 (parallel review 2026-12-02)


def _prog_read(log_path, st):
    """improvement 2026-12-01 (I10): the run log is parsed INCREMENTALLY - every 1.5 s the whole log (4 MB = 0.4 s) was read and searched
    15 times while a scan ran. Only complete new lines are read; every pattern is line-local, so the numbers are the same."""
    s_ = _prog_state.get(log_path)
    if not s_ or st.st_size < s_['off'] or s_.get('ino') != st.st_ino:
        s_ = _prog_state[log_path] = {'off': 0, 'ino': st.st_ino, 'cnt': dict.fromkeys(_PROG_PATS, 0), 'pos': None, 'ts': [],
                                      'blocked': False, 'mp': None, 'times': {'start': None, 'books_end': None, 'series': None, 'missing': None, 'end': None}}
    if st.st_size > s_['off']:
        with open(log_path, 'rb') as f:
            f.seek(s_['off']); raw = f.read(st.st_size - s_['off'])
        cut = raw.rfind(b'\n') + 1
        if cut:
            txt = raw[:cut].decode('utf-8', errors='replace'); s_['off'] += cut
            for k, pat in _PROG_PATS.items(): s_['cnt'][k] += len(re.findall(pat, txt))
            if pos := RE_PROG.findall(txt): s_['pos'] = pos[-1]
            s_['ts'] = (s_['ts'] + _RE_PROG_TS.findall(txt))[-150:]
            s_['blocked'] = s_['blocked'] or bool(re.search(r'Goodreads still blocks|Bot challenge', txt))
            for m_ in re.finditer(r'… (\d+)/(\d+) series checked', txt): s_['mp'] = (int(m_.group(1)), int(m_.group(2)))
            _step_read(s_, txt)
            t_ = _log_times(txt)
            for k in ('start', 'series', 'missing', 'end'):
                if s_['times'][k] is None: s_['times'][k] = t_[k]
            if t_['books_end']: s_['times']['books_end'] = t_['books_end']
    return s_


def run_progress(log_path, run=None):
    """Live numbers parsed from the run log: position, ETA, current book and counters."""
    try: st = os.stat(log_path)
    except OSError: return {}
    hit = _prog_cache.get(log_path)
    if hit and hit[0] == (st.st_size, st.st_mtime): return _with_tail(hit[1], run)
    try:
        with _PROG_LOCK: s_ = _prog_read(log_path, st)  # F196: two polls at once counted the new lines twice
    except OSError: return {}
    n, total, eta, title, asin = s_['pos'] if s_['pos'] else (0, 0, '', '', '')
    n, total = int(n), int(total)
    d = {'n': n, 'total': total, 'pct': round(100 * n / total, 1) if total else 0, 'eta': eta, 'title': title, **s_['cnt'], 'goodreads_blocked': s_['blocked']}
    # speed and expected end: from the timestamps of the progress lines (books FINISHED per minute over the last ~150 books)
    ts = s_['ts']
    if len(ts) >= 5:
        try:
            t = [(datetime.strptime(x, '%Y-%m-%d %H:%M:%S'), int(k)) for x, k in ts[-150:]]
            mins = (t[-1][0] - t[0][0]).total_seconds() / 60
            if mins > 0:
                d['speed'] = round((t[-1][1] - t[0][1]) / mins, 1)
                left = total - n
                if d['speed'] > 0 and left > 0:
                    d['finish'] = (datetime.now() + timedelta(minutes=left / d['speed'])).strftime('%H:%M')
        except ValueError: pass
    d['_t'], d['_mp'], d['_step'] = dict(s_['times']), s_['mp'], dict(s_.get('step') or {})
    _prog_cache[log_path] = ((st.st_size, st.st_mtime), d)
    return _with_tail(d, run)

def _with_tail(d, run):
    """The cached log numbers + the time-dependent estimate (recomputed each call: quiet phases would freeze it)."""
    out = {k: v for k, v in d.items() if not k.startswith('_')}
    try:
        if d.get('_t'): _tail_eta(out, d['_t'], d['_mp'], run)
    except Exception: pass  # the estimate is a nicety: never break the progress view
    try: _step_view(out, d.get('_step') or {}, d.get('_t') or {})
    except Exception: pass
    return out


# F805 (user 2026-12-22: 'the bar is half through and not even the backup is done'): the bar was elapsed time / (elapsed + estimated time) of
# the whole run - the 5 min of the ABS backup counted as progress and the e-book part (hours) was missing. Now: the step the run is in, and
# how much of THAT step is really done.
RE_STEP805 = re.compile(r'^(?P<ts>\d{4}-\d\d-\d\d \d\d:\d\d:\d\d),\d+ - \w+ - ' r'(?:.*?(?P<bk0>💾 ABS is creating its backup)|.*?💾 ABS backup running: .*?about (?P<bk>\d+) %(?:, (?P<bkl>[\d:]+) min left)?|.*?(?P<bk1>💾 ABS backup (?:created|skipped))'
                        r'|\((?P<n>\d+)/(?P<t>\d+)\) \[ETA|.*?(?P<lib>SERIES & LIBRARY TASK)|.*?(?P<mi>Missing volumes: checking|Fingerprints refreshed)|.*?… (?P<mn>\d+)/(?P<mt>\d+) series checked'
                        r'|.*?📕 E-books: \d+ due, this run (?P<e0>\d+)|.*?📕 E-books: (?P<en>\d+)/(?P<et>\d+) done|.*?📕 E-books: (?P<sw>\d+)/(?P<swt>\d+) known books looked through)', re.M)


def _step_read(s_, txt):
    for m in RE_STEP805.finditer(txt):
        g = m.groupdict(); at = datetime.strptime(m.group('ts'), '%Y-%m-%d %H:%M:%S'); cur = s_.get('step') or {}
        if g['bk0'] or g['bk']: name, n, t = 'backup', int(g['bk'] or 0), 100
        elif g['bk1']: name, n, t = 'start', 0, 0
        elif g['n']: name, n, t = 'books', int(g['n']) - 1, int(g['t'])  # '(3/50)' = book 3 begins
        elif g['lib']: name, n, t = 'library', 0, 0
        elif g['mi']: name, n, t = 'missing', 0, 0
        elif g['mn']: name, n, t = 'missing', int(g['mn']), int(g['mt'])
        elif g['e0']: name, n, t = 'ebooks', 0, int(g['e0'])
        elif g['en']: name, n, t = 'ebooks', int(g['en']), int(g['et'])
        else: name, n, t = 'ebooks2', int(g['sw']), int(g['swt'])
        since = cur['since'] if cur.get('name') == name else at
        s_['step'] = {'name': name, 'n': max(n, cur.get('n', 0)) if cur.get('name') == name and cur.get('t') == t else n, 't': t, 'since': since, 'at': at, 'left': g['bkl']}


def _step_view(d, s, t):
    """Sets phase / pct / eta / finish of the current step from what is really done in it. No estimate from under 3 finished units."""
    if not s:
        if d.get('total'): return  # book lines without a time stamp
        d.update(phase='start', pct=0, eta='', finish=''); return
    now = datetime.now(); n, tot = s['n'], s['t']; el = (now - s['since']).total_seconds(); left = None
    tail_ = (d.get('phase'), d.get('eta'), d.get('finish')); name = 'library' if s['name'] == 'books' and tail_[0] == 'library' else s['name']  # the last book began
    d['phase'] = name
    if name == 'library' or (name == 'missing' and not n):  # nothing countable: the time the last run needed for it (_tail_eta)
        if tail_[0] != name: d.update(eta='', finish='', pct=0); return
        lt_ = datetime.strptime(tail_[2], '%H:%M') if tail_[2] else None
        left = (lt_.replace(year=now.year, month=now.month, day=now.day) - now).total_seconds() if lt_ else 0
        left = left + 86400 if left < -43200 else max(left, 15)
        d['pct'] = round(min(95, 100 * el / (el + left)), 1); return
    if tot and s['name'] != 'backup' and n >= 3: left = max((s['at'] - s['since']).total_seconds(), 1) / n * (tot - n) - (now - s['at']).total_seconds()
    if s['name'] == 'backup' and s.get('left'): left = int(s['left'].split(':')[0]) * 60 + int(s['left'].split(':')[1]) - (now - s['at']).total_seconds()
    if s['name'] == 'books' and tot and n + 1 >= tot: left = None
    d['pct'] = round(min(99, 100 * n / tot), 1) if tot else 0
    if tot and s['name'] != 'backup': d['n'], d['total'] = n, tot
    left = max(left, 5) if left is not None else None
    d['eta'] = _fmt_left(left) if left is not None else ''
    d['finish'] = (now + timedelta(seconds=left)).strftime('%H:%M') if left is not None else ''
    d['step_min'] = int(el // 60)


_RE_TS = r'^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d),\d+ - \w+ - '
_tail_cache = {}

def _fmt_left(sec):
    sec = max(0, int(sec))
    return f"{sec // 3600}h {sec % 3600 // 60}m" if sec >= 3600 else (f"{sec // 60}m {sec % 60}s" if sec >= 60 else f"{sec}s")

def _log_times(txt):
    """Time stamps of a run log: last book line, series task start, fingerprint refresh (= missing volumes start), end."""
    ts = lambda m: datetime.strptime(m.group(1), '%Y-%m-%d %H:%M:%S') if m else None
    last = None
    for last in re.finditer(_RE_TS + r'\(\d+/\d+\) \[ETA', txt, re.M): pass
    return {'start': ts(re.search(_RE_TS, txt, re.M)), 'books_end': ts(last),
            'series': ts(re.search(_RE_TS + r'.*SERIES & LIBRARY TASK', txt, re.M)),
            'missing': ts(re.search(_RE_TS + r'.*(?:Fingerprints refreshed|Missing volumes: checking)', txt, re.M)),
            'end': ts(re.search(_RE_TS + r'.*Duration: ', txt, re.M))}

def _prev_tail(kind, current_log):
    """Seconds the last finished run of the same kind spent AFTER its books, before the missing-volumes step (series & library
    task, author/series merges, report). The missing-volumes step is estimated separately (it varies 30 s - 15 min)."""
    key = (kind, current_log)
    if key in _tail_cache: return _tail_cache[key]
    val = None
    runs_ = [r for r in RUNNER.runs() if r.get('kind') == kind and r.get('status') in ('ok', 'warning') and r.get('log')]
    for r in runs_[:5]:
        p = safe_path('log', r['log'])
        if not p or os.path.realpath(p) == os.path.realpath(current_log): continue
        try: t = _log_times(open(p, encoding='utf-8', errors='replace').read())
        except OSError: continue
        if t['books_end'] and t['end']:
            a = ((t['missing'] or t['end']) - t['books_end']).total_seconds()
            val = (max(0.0, a), bool(t['series']), bool(t['missing']))
            break
    _tail_cache[key] = val
    return val

def _missing_estimate(at):
    """Missing-volumes step: about 30 s with fresh Audible series lists, plus ~1.3 s per list that has expired by then
    (2026-11-16: 358 expired lists took 8 min - the run looked stuck at 100 %)."""
    try:
        days = float(load_settings().get('SERIES_LIST_DAYS') or 1)
        cache = _load_json(os.path.join(CONFIG_DIR, 'series_members.json'), {})
    except Exception: return 30
    lim = datetime.now(timezone.utc) + (at - datetime.now()) - timedelta(days=days)  # lists older than this have expired by 'at'
    old = 0
    for k, v in cache.items():
        if not k.startswith('v2|') or not isinstance(v, dict): continue
        try: old += datetime.fromisoformat(v['ts']) < lim
        except (KeyError, TypeError, ValueError): pass
    return 30 + 1.3 * old

def _tail_eta(d, t, mp, run):
    """Time left INCLUDING the tasks after the books (user 2026-11-16: the ETA ended with the last book, the library tasks were
    not counted - the run sat at 100 % for 10+ minutes). Sets eta / finish / pct for the whole run and a phase label."""
    kind = (run or {}).get('kind') or 'full'
    if kind not in ('full', 'series'): return
    prev = _prev_tail(kind, (run or {}).get('_log_path') or '')
    if not prev: return
    tail_a, has_series, has_missing = prev
    now = datetime.now()
    if not t['start']: return
    books_left = 0.0
    if d.get('total') and d.get('n', 0) < d['total'] and not t['series']:
        if not d.get('speed'): return  # no speed yet: keep the script's own book ETA
        books_left = (d['total'] - d['n']) / d['speed'] * 60
    miss_ = (_missing_estimate(now + timedelta(seconds=books_left + tail_a)) if has_missing else 0)
    if t['missing']:  # missing-volumes step running: its progress lines refine the estimate
        el = (now - t['missing']).total_seconds()
        if mp and mp[0] > 0: left = max(el / mp[0] * (mp[1] - mp[0]), 10)
        else: left = max(miss_ - el, 15)
        d['phase'] = 'missing'
    elif t['series'] or (d.get('total') and d.get('n') == d['total']):
        el = (now - (t['books_end'] or now)).total_seconds()
        left = max(tail_a - el, 15) + miss_
        d['phase'] = 'library'
    else:
        left = books_left + tail_a + miss_
        d['phase'] = 'books'
    done_s = (now - t['start']).total_seconds()
    d['eta'] = _fmt_left(left)
    d['finish'] = (now + timedelta(seconds=left)).strftime('%H:%M')
    d['pct'] = round(min(99.5, 100 * done_s / (done_s + left)), 1) if done_s + left > 0 else d.get('pct', 0)

def read_tail(path, offset=0, max_bytes=400_000):
    try:
        size = os.path.getsize(path)
        if offset == 0 and size > max_bytes: offset = size - max_bytes
        with open(path, 'rb') as f:
            f.seek(offset); data = f.read()
        return data.decode('utf-8', 'replace'), offset + len(data)
    except OSError:
        return '', offset


def zip_logs():
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, 'w', zipfile.ZIP_DEFLATED) as z:
        for f in log_files():
            p = safe_path(f['dir'], f['name'])
            if p: z.write(p, f"{f['dir']}s/{f['name']}")
    buf.seek(0)
    return buf


# ---------------------------------------------------------------- manual fix input
RE_ASIN = re.compile(r'^[A-Z0-9]{10}$')

def parse_fix_input(text):
    """Detects what was pasted: ASIN, Audible link (any store), Goodreads link or Hardcover link."""
    t = (text or '').strip()
    if not t: return {}
    if RE_ASIN.match(t.upper()) and not t.startswith('http'): return {'asin': t.upper()}
    if 'audible.' in t:
        m = re.search(r'/(?:pd|ac)/(?:[^/?#]*/)?([A-Z0-9]{10})(?:[/?#]|$)', t) or re.search(r'\b(B0[A-Z0-9]{8}|\d{9}[\dX])\b', t)
        store = re.search(r'audible\.([a-z.]+?)(?:/|$)', t)
        if m: return {'asin': m.group(1), 'store': store.group(1) if store else None}
    if 'goodreads.com' in t:
        m = re.search(r'goodreads\.com/book/show/(\d+)', t)
        if m: return {'goodreads': f"https://www.goodreads.com/book/show/{m.group(1)}"}
    if 'hardcover.app' in t:
        m = re.search(r'hardcover\.app/books/([\w-]+)', t)
        if m: return {'hardcover': f"https://hardcover.app/books/{m.group(1)}"}
    return {'error': 'Not recognised. Expected: ASIN, Audible, Goodreads or Hardcover link.'}


PROBLEM_STATUSES = ('not_found', 'other_edition', 'no_ratings_yet', 'error')


def select_items(s, mode, text='', limit=300):
    """Book keys for the start dialog: 'problems' (last result not ok), 'new' (never checked), 'list' (keys, item ids or titles,
    one per line). Returns (keys, note). 'all' = None (the script picks the due books itself)."""
    res = results()
    if mode == 'problems':
        ign_ = {k for k, v in overrides().items() if isinstance(v, dict) and v.get('ignore')}  # F328
        keys = [k for k, r in res.items() if r.get('status') in PROBLEM_STATUSES and k not in ign_]
        return keys[:limit], f"{len(keys)} problem books" + (f", the first {limit}" if len(keys) > limit else '')
    libs = [l for l in (s.get('LIBRARY_IDS') or '').replace(';', ',').split(',') if l.strip()]
    if mode == 'new':
        keys = []
        for lib in libs:
            try:
                for it in abs_get(s, f'/api/libraries/{lib.strip()}/items', timeout=60).json().get('results') or []:
                    k = f"{lib.strip()}_{it['id']}"
                    if k not in res: keys.append(k)
            except (requests.RequestException, ValueError): pass
        return keys[:limit], f"{len(keys)} never checked books" + (f", the first {limit}" if len(keys) > limit else '')
    if mode == 'list':
        by_title, by_id = {}, {}
        for k, r in res.items():
            by_title.setdefault((r.get('title') or '').strip().lower(), []).append(k); by_id[k.split('_', 1)[-1]] = k
        keys, unknown = [], []
        for line in (text or '').splitlines():
            t = line.strip()
            if not t: continue
            if '_' in t and t.split('_', 1)[0] in libs: keys.append(t)
            # code loop 2026-12-01 (F154): a bare item id always got the FIRST library - a book of another library was skipped as 'not in ABS'
            elif re.fullmatch(r'[0-9a-f-]{36}', t) and libs: keys.append(by_id.get(t) or f"{libs[0].strip()}_{t}")
            elif t.lower() in by_title: keys += by_title[t.lower()]
            else: unknown.append(t)
        keys = list(dict.fromkeys(keys))
        return keys[:limit], f"{len(keys)} books from the list" + (f", the first {limit}" if len(keys) > limit else '') + (f"; not found: {', '.join(unknown[:5])}" if unknown else '')  # F243
    return None, 'all due books'


# ---------------------------------------------------------------- release calendar (Google)
CALENDAR_STATE_FILE = os.path.join(CONFIG_DIR, 'calendar_state.json')


def calendar_state(): return _load_json(CALENDAR_STATE_FILE, {})


def calendar_sync(s, dry=False, key=None, cal=None):
    """Announced volumes -> the Google calendar (webui/gcal.py). Returns (ok, counts or None, error text). Never raises;
    a real sync remembers its result in calendar_state.json (settings page)."""
    from webui import gcal
    key, cal = key or s.get('GCAL_KEY') or '', (cal or s.get('GCAL_CALENDAR_ID') or '').strip()
    res = (False, None, '')
    try:
        if not key or not cal: raise gcal.CalendarError('calendar ID and service account key are needed')
        sess, _email = gcal.session(key)
        rep = _load_json(os.path.join(REPORT_DIR, 'missing_in_series.json'), {})
        # code loop 2026-12-01 (F120): no (readable) report = 'no event wanted' - every future release event was deleted until the next
        # good report. Without the report's series list nothing is synced
        if not isinstance(rep, dict) or not isinstance(rep.get('series'), list):
            raise gcal.CalendarError('the missing-volumes report is not there (yet) - calendar left as it is')
        wanted = gcal.wanted_events(rep, missing_hidden())
        res = (True, dict(gcal.sync(sess, cal, wanted, dry=dry), wanted=len(wanted)), '')
    except gcal.CalendarError as e: res = (False, None, str(e))
    except Exception as e: res = (False, None, f'{type(e).__name__}: {e}')
    if not dry:
        try: _save_json(CALENDAR_STATE_FILE, {'at': datetime.now().isoformat(timespec='seconds'), 'ok': res[0], 'counts': res[1], 'error': res[2]})
        except (OSError, RuntimeError): pass  # F143: 'never raises' (F134 refuses a file it could not read)
        if not res[0]:
            import logging; logging.getLogger('webui').warning(f"Release calendar: {res[2]}")
    return res


# ---------------------------------------------------------------- Goodreads background mode
GR_MODE_FILE = os.path.join(CONFIG_DIR, 'goodreads_mode.json')


class GoodreadsBackground:
    """User 2026-11-18: Goodreads in its own mode. While no other script runs, ONE long-lived abs_ratings.py process
    (GR_BACKGROUND=1) asks one book every GR_MODE_MINUTES. RunManager.start() stops it first (SIGTERM: the current book
    is finished), this loop starts it again when the scan is over. It is no 'run': no entry in the scan list."""

    def __init__(self):
        self.proc, self.out, self.lock, self.started_with = None, None, threading.Lock(), None

    def running(self): return self.proc is not None and self.proc.poll() is None

    def wanted(self, s):
        return bool(s.get('GOODREADS_ENABLED') and s.get('ABS_URL') and s.get('API_TOKEN') and str(s.get('LIBRARY_IDS') or '').strip())

    @staticmethod
    def fingerprint(s): return json.dumps(s, sort_keys=True, default=str)

    def start(self, s):
        with self.lock:
            if self.running(): return
            self.started_with = self.fingerprint(s)
            os.makedirs(LOG_DIR, exist_ok=True)
            day = datetime.now().strftime('%Y%m%d')
            env = script_env(s, {'RUN_ID': f'goodreads-{day}', 'GR_BACKGROUND': '1', 'DRY_RUN': 'true' if s.get('DRY_RUN') else 'false'})
            self.out = open(os.path.join(LOG_DIR, f'console_goodreads-{day}.log'), 'a', encoding='utf-8')
            self.proc = subprocess.Popen([sys.executable, '-u', os.path.join(APP_DIR, 'abs_ratings.py')], cwd=APP_DIR, env=env,
                                         stdout=self.out, stderr=subprocess.STDOUT, start_new_session=True)

    def stop(self, timeout=90):
        """Ends the mode (the current book is finished first); returns when the process is gone."""
        with self.lock:
            if not self.running(): return
            try: os.killpg(self.proc.pid, signal.SIGTERM)
            except (ProcessLookupError, PermissionError): self.proc.terminate()
            try: self.proc.wait(timeout)
            except subprocess.TimeoutExpired:
                try: os.killpg(self.proc.pid, signal.SIGKILL)
                except (ProcessLookupError, PermissionError): self.proc.kill()
                self.proc.wait()
            if self.out: self.out.close()
            self.proc = self.out = None
            if hasattr(self, '_bo'): self._bo['stopped'] = True  # F195: stopped by us (scan / settings) - no back-off

    def loop(self):
        time.sleep(30)  # let the web UI come up first
        while True:
            try:
                s = load_settings()
                if not self.wanted(s): self.stop()
                elif self.running() and self.started_with != self.fingerprint(s):
                    self.stop()  # settings changed (e.g. minutes per book): the next round starts it with the new ones
                elif not self.running():
                    # F195 (parallel review 2026-12-02): a process that ended by itself within a minute (ABS down, wrong token) was started again
                    # every 20 s - each start overwrote last_run.env and the debug bundle. Growing pause: 5 min, 10, 20 ... 1 h
                    st_ = getattr(self, '_bo', {'t': 0.0, 'n': 0, 'until': 0.0})
                    if st_['t'] and time.time() - st_['t'] < 60 and not st_.get('stopped'):
                        st_['n'] += 1; st_['until'] = time.time() + min(300 * 2 ** (st_['n'] - 1), 3600); st_['t'] = 0.0
                    elif st_['t'] and time.time() - st_['t'] >= 60: st_['n'] = 0
                    self._bo = st_
                    if time.time() >= st_['until']:
                        with RUNNER.lock:  # RunManager.start() holds this lock while it stops us and starts its script
                            if not RUNNER.running():
                                self.start(s); st_['t'] = time.time(); st_['stopped'] = False
            except Exception: _loop_error('Goodreads mode')
            time.sleep(20)

    def status(self):
        st = _load_json(GR_MODE_FILE, {})
        s = load_settings()
        pu = st.get('pause_until') if (st.get('pause_until') or '') > datetime.now().isoformat(timespec='seconds') else None
        nxt = None
        if st.get('last_at') and not pu:
            try: nxt = max(0, round((datetime.fromisoformat(st['last_at']) + timedelta(minutes=float(s.get('GR_MODE_MINUTES') or 5)) - datetime.now()).total_seconds() / 60))
            except ValueError: nxt = None
        return {'on': bool(s.get('GOODREADS_ENABLED')), 'running': self.running(), 'scan': RUNNER.running(),
                'today': st.get('today', 0) if st.get('day') == datetime.now().date().isoformat() else 0, 'daily': s.get('GR_MODE_DAILY') or 300,
                'pause_until': pu, 'blocks': st.get('blocks', 0), 'last_at': st.get('last_at'), 'next_min': nxt,
                'found': sum(1 for v in _load_json(os.path.join(CONFIG_DIR, 'source_state.json'), {}).values()
                             if isinstance(v, dict) and (v.get('goodreads') or {}).get('st') == 'found')}


GR_BG = GoodreadsBackground()
