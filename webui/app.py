"""ABS Ratings web UI (Flask). Start: python -m webui.app (port 47823, data folder /config)."""
import json, os, re, functools, difflib, threading, time
from markupsafe import Markup
from collections import Counter
from datetime import datetime

from flask import Flask, render_template, request, redirect, url_for, session, jsonify, send_file, abort, flash, g, has_request_context

from webui import core, i18n

app = Flask(__name__)
app.secret_key = core.load_settings()['secret_key']
app.config.update(SESSION_COOKIE_HTTPONLY=True, SESSION_COOKIE_SAMESITE='Lax')

PROBLEM_STATUS = {'not_found': 'Not found', 'error': 'Error', 'other_edition': 'Other edition', 'no_ratings_yet': 'No ratings yet'}
STATUS_LABEL = dict(PROBLEM_STATUS, ok='OK', ignored='Ignored')


def lang():
    """UI language of this request (settings: UI_LANGUAGE, default English)."""
    if not has_request_context():  # outside a request (tests, background): the saved setting
        try: return core.load_settings().get('UI_LANGUAGE') or 'en'
        except Exception: return 'en'
    if 'lang' not in g:
        try: g.lang = core.load_settings().get('UI_LANGUAGE') or 'en'
        except Exception: g.lang = 'en'
    return g.lang


def T(text, **kw): return i18n.t(text, lang(), **kw)


app.jinja_env.globals['_'] = T
from webui.icons import icon, moon
app.jinja_env.globals['moon'] = moon
app.jinja_env.globals['icon'] = icon
REASON_DE = {
    'No ASIN and no match found on Audible': 'Keine ASIN und kein Treffer bei Audible',
    'ASIN not available in any Audible store, no replacement found': 'ASIN in keinem Audible-Shop verfügbar, kein Ersatz gefunden',
    'No ratings found on Audible': 'Keine Bewertungen bei Audible gefunden',
    'On Audible, but no ratings yet': 'Bei Audible vorhanden, aber noch keine Bewertungen',
    'metadata skipped (Audible data does not fit this book)': 'Metadaten nicht übernommen (Audible-Daten passen nicht zu diesem Buch)',
    'Goodreads not found': 'Goodreads nicht gefunden', 'Goodreads blocked': 'Goodreads gesperrt', 'Goodreads disabled': 'Goodreads aus',
    'Hardcover not found': 'Hardcover nicht gefunden', 'Hardcover blocked': 'Hardcover übersprungen (Limit/Token)',
}
def de(text):
    """Script reasons are English: translated only for the German UI."""
    if not text or lang() != 'de': return text
    if text.startswith('Ratings of another edition'): return text.replace('Ratings of another edition', 'Bewertungen einer anderen Ausgabe').replace('ASIN not available anymore', 'ASIN nicht mehr verfügbar')
    return REASON_DE.get(text, text)
app.jinja_env.filters['de'] = de


FIELD_NAMES = {'entry': 'Empty entry', 'asin': 'ASIN', 'title': 'Title', 'subtitle': 'Subtitle', 'description': 'Description', 'genres': 'Genres', 'cover': 'Cover',
               'language': 'Language', 'publisher': 'Publisher', 'publishedYear': 'Year', 'year_shown': 'Year (audiobook)', 'narrators': 'Narrators', 'authors': 'Authors',
               'series': 'Series', 'isbn': 'ISBN', 'explicit': 'Explicit', 'abridged': 'Abridged', 'tags': 'Tags', 'author': 'Empty author', 'chapters': 'Chapters',
               'author_description': 'Author biography', 'author_image': 'Author photo', 'author_asin': 'Author ID', 'series_name': 'Series name'}


def field_label(f): return T(FIELD_NAMES.get(f, f))
# F1350: where the later value of a new book came from, in plain words (the journal's source stands in the tooltip); the first pattern that fits
NEW_SOURCES1350 = ((r'^(?:reapply:)?(?:audible|asin|online|proven)', 'Audible'), (r'hardcover|_hc', 'Hardcover'), (r'twin', "the book's other edition (audiobook / e-book)"), (r'folder', 'the folder name'),
                   (r'^graphic_audio|^manga', 'the step for this library'), (r'^(?:file|spoken|ebook_opf|ebook_content)', 'the file itself'), (r'series|number|umbrella|franchise', 'a check of the whole series'), (r'spelling|normalize|clean|title_form|own_title|bare_title|order', 'a rule for spelling and form'))


def new_source1350(x):
    if x.get('by') == 'you': return T('you')
    return T(next((n for rx, n in NEW_SOURCES1350 if re.search(rx, x['source'])), 'another rule of the tool')) if x.get('source') else T('the tool')


def human_value(v, field=''):
    """A journal / planned value as people read it: series 'Name #1; Other #2', lists comma-separated, yes/no, '–' for empty.
    (The journal keeps the raw ABS values for undo; this is only how they are shown.)"""
    if v is None or v == '' or v == [] or v == {}: return '–'
    if isinstance(v, bool): return T('yes') if v else T('no')
    if isinstance(v, dict):
        if v.get('name'): return human_value([v], field)
        return ', '.join(f"{k}: {human_value(x)}" for k, x in v.items())
    if isinstance(v, (list, tuple)):
        out = []
        for x in v:
            if isinstance(x, dict):
                n = x.get('name') or x.get('title') or ''
                seq = x.get('sequence') if x.get('sequence') not in (None, '') else x.get('part')
                out.append(f"{n} #{seq}" if seq not in (None, '') else n)
            else: out.append(str(x))
        return ('; ' if field == 'series' else ', ').join(o for o in out if o) or '–'
    return str(v)


app.jinja_env.filters['hv'] = human_value
app.jinja_env.filters['entry_id'] = core.entry_id  # F510: history search posts the shown ids

LIST_FIELDS = {'authors', 'narrators', 'genres', 'tags', 'series'}


def _items(v, field):
    if v is None or v == '' or v == []: return []
    if isinstance(v, (list, tuple)): return [human_value([x], field) for x in v]
    return [human_value(v, field)]


def diff_value(v, other, field='', new=False):
    """The value with its differences marked: removed parts red (old side), added parts green (new side).
    Lists: per entry. Short texts: per word, unless nearly everything changed (then the whole value).
    Single values (ASIN, ISBN, year): the whole value."""
    esc = lambda x: str(Markup.escape(x))
    cls = 'ins' if new else 'del'
    mark = lambda x: f'<span class="{cls}">{esc(x)}</span>'
    if v is None or v == '' or v == []: return Markup('–')
    if other is None or other == '' or other == []:  # all new / all removed
        return Markup(mark(human_value(v, field)))
    if field in LIST_FIELDS or isinstance(v, (list, tuple)):
        mine, theirs = _items(v, field), set(_items(other, field))
        sep = '; ' if field == 'series' else ', '
        return Markup(sep.join(esc(x) if x in theirs else mark(x) for x in mine))
    a, b = human_value(v, field), human_value(other, field)
    if a == b: return Markup(esc(a))
    wa, wb = a.split(), b.split()
    if len(wa) <= 1 or len(wb) <= 1: return Markup(mark(a))
    # opcodes over (other -> this) for the new side, (this -> other) for the old side; we print only THIS side's words
    sm = difflib.SequenceMatcher(None, wb, wa) if new else difflib.SequenceMatcher(None, wa, wb)
    if sm.ratio() < 0.4: return Markup(mark(a))  # nearly everything differs: one mark, no patchwork
    out = []
    for op, i1, i2, j1, j2 in sm.get_opcodes():
        words = wa[j1:j2] if new else wa[i1:i2]
        if not words: continue
        out.append(' '.join(esc(w) for w in words) if op == 'equal' else mark(' '.join(words)))
    return Markup(' '.join(out))


app.jinja_env.filters['hvd'] = diff_value
app.jinja_env.globals['field_label'] = field_label
app.jinja_env.globals['new_source'] = new_source1350

# Scan result line as people read it. The stored summary ('Proc: 25 | New: 3 | ManUpd: 0 | ... | ⚠️ Goodreads blocked') stays as it is
# (notifications use it); here zeros are left out, the short keys get words and warnings get their own line without emoji.
SUMMARY_LABELS = {'Proc': '%(n)s checked', 'New': '%(n)s rated', 'ManUpd': '%(n)s changed by hand', 'MetaUpd': '%(n)s with new metadata',
                  'ASIN+': '%(n)s ASINs found', 'Mig': '%(n)s ASINs replaced', 'ISBN+': '%(n)s ISBNs added', 'Fix': '%(n)s ISBNs fixed',
                  'NoRatYet': '%(n)s without ratings yet', 'GR-': '%(n)s not on Goodreads', 'Cover+': '%(n)s covers',
                  'Series merged': '%(n)s series merged', 'Err': '%(n)s errors', 'GR deferred': '%(n)s Goodreads lookups deferred'}
SUMMARY_ONE = {'ASIN+': '%(n)s ASIN found', 'Mig': '%(n)s ASIN replaced', 'ISBN+': '%(n)s ISBN added', 'Fix': '%(n)s ISBN fixed',
               'Series merged': '%(n)s series merged (one)', 'Err': '%(n)s error', 'GR deferred': '%(n)s Goodreads lookup deferred'}  # n == 1
_EMOJI_LEAD = re.compile(r'^[\s☀-➿\U0001F300-\U0001FAFF️]+')


def run_summary(text):
    from markupsafe import escape
    parts = [p.strip() for p in (text or '').split(' | ') if p.strip()]
    counts, notes, known = [], [], 0
    for p in parts:
        m = re.fullmatch(r'([A-Za-z][A-Za-z+\- ]*?): (\d+)', p)
        if m and m.group(1) in SUMMARY_LABELS:
            known += 1
            n = int(m.group(2))
            if m.group(1) == 'Mig' and n and re.search(rf'(?:^| \| )ASIN\+: {n}(?: \||$)', text or ''): continue  # 'found' = 'replaced': once
            if n or m.group(1) == 'Proc':
                s = escape(T(SUMMARY_ONE.get(m.group(1)) if n == 1 and m.group(1) in SUMMARY_ONE else SUMMARY_LABELS[m.group(1)], n=n))
                counts.append(Markup(f'<span class="err">{s}</span>') if m.group(1) == 'Err' else s)
        elif p == 'DRY RUN': known += 1  # the 'Test run' tag next to the scan says it already
        else: notes.append(_EMOJI_LEAD.sub('', p))
    if not known: return escape(_EMOJI_LEAD.sub('', text or ''))  # not a scan summary (error text, apply, undo): as it is
    if len(counts) == 1 and known > 1: counts.append(escape(T('nothing changed')))
    out = Markup(' · ').join(counts)
    for nt in notes: out += Markup('<span class="sumnote">') + escape(nt) + Markup('</span>')
    return out


app.jinja_env.filters['run_summary'] = run_summary

# Run names are stored in English when the run starts ('Quick mode: 3 new book(s)'); shown in the UI language (user 2026-11-24)
RUN_LABELS = [(r'Quick mode: (?P<n>\d+) new book\(s\)', 'Quick mode: %(n)s new books', 'Quick mode: 1 new book'),
              (r'(?P<n>\d+) books from the review list(?: \(.*\))?', '%(n)s books from the review list', None),
              (r'(?P<n>\d+) × (?P<k>.+) from the review list', '%(n)s × %(k)s from the review list', None),
              (r'(?P<n>\d+) × from the review list', '%(n)s × from the review list', None),
              (r'Series removed from the review list: (?P<t>.+)', 'Series removed (review list): %(t)s', None),
              (r'Genre or tag removed from the review list: (?P<t>.+)', 'Genre or tag removed (review list): %(t)s', None),
              (r'(?P<k>Authors|Title|Isbn|ASIN|Hardcover|Language) from the review list: (?P<t>.+)', '%(k)s from the review list: %(t)s', None),
              (r'(?P<k>Test run|Scan|Single book|Undo): (?P<t>.+)', '%(k)s: %(t)s', None),
              (r'Series renamed: (?P<t>.+)', 'Series renamed: %(t)s', None),
              (r'Change all rating symbols \((?P<t>.+)\)', 'Change all rating symbols (%(t)s)', None)]


def _offset():
    """Log offset of a progress request; a broken value starts at 0 (code loop 2026-11-30, F109: 'offset=abc' gave HTTP 500)."""
    try: return max(0, int(request.args.get('offset', 0)))
    except (TypeError, ValueError): return 0


def run_label(lab):
    lab = str(lab or '')
    for rx, many, one in RUN_LABELS:
        m = re.fullmatch(rx, lab)
        if m:
            g = {k: (T({'Isbn': 'ISBN'}.get(v, v)) if k == 'k' else v) for k, v in m.groupdict().items()}
            return T(one if one and g.get('n') == '1' else many, **g)
    return T(lab)


app.jinja_env.filters['run_label'] = run_label


def login_required(view):
    @functools.wraps(view)
    def wrapped(*a, **kw):
        if not session.get('auth'): return redirect(url_for('login', next=request.path))
        if core.load_settings().get('must_change_password') and request.endpoint not in ('password', 'logout'):
            return redirect(url_for('password'))
        return view(*a, **kw)
    return wrapped


@app.context_processor
def inject():
    s = core.load_settings()
    nxt = core.next_run_time(s)
    return {'running': core.RUNNER.running(), 'current_run': core.RUNNER.current, 'next_run': nxt,
            'choice_label': lambda o: T(core.CHOICE_LABELS.get(o, o)), 'status_label': {k: T(v) for k, v in STATUS_LABEL.items()}, 'app_version': core.APP_VERSION, 'update_available': core.update_available(), 'abs_base': (s.get('ABS_URL') or '').rstrip('/'), 'lang': lang(), 'js_i18n': i18n.DE if lang() == 'de' else {}}


# ---------------------------------------------------------------- auth
LOGIN_MAX_FAILS, LOGIN_LOCK_SECONDS = 5, 60  # after 5 wrong passwords in a row from one address: 60 s no login from there
_LOGIN_FAILS = {}  # remote address -> (wrong passwords in a row, monotonic time of the last one)
_LOGIN_LOCK = threading.Lock()


def safe_next(target):
    """Only a path of this app is a valid target after the login ('/books'); 'https://other.site' or '//other.site' is not."""
    t = (target or '').strip()
    if not t.startswith('/') or t.startswith('//') or t.startswith('/\\') or any(ord(c) < 32 for c in t): return url_for('dashboard')
    return t


def login_wait(addr):
    """Seconds this address still has to wait before the next try (0 = may try)."""
    with _LOGIN_LOCK:
        n, last = _LOGIN_FAILS.get(addr, (0, 0.0))
        if n < LOGIN_MAX_FAILS: return 0
        left = LOGIN_LOCK_SECONDS - (time.monotonic() - last)
        if left <= 0: _LOGIN_FAILS.pop(addr, None); return 0
        return int(left) + 1


@app.route('/login', methods=['GET', 'POST'])
def login():
    if request.method == 'POST':
        addr = request.remote_addr or '?'
        wait = login_wait(addr)
        if wait:
            flash(T('Too many wrong passwords - please wait %(s)s seconds.', s=wait), 'error')
            return render_template('login.html')
        if core.check_password(core.load_settings(), request.form.get('password')):
            with _LOGIN_LOCK: _LOGIN_FAILS.pop(addr, None)
            session.clear(); session['auth'] = True; session.permanent = True
            return redirect(safe_next(request.args.get('next')))
        with _LOGIN_LOCK:
            if len(_LOGIN_FAILS) > 1000: _LOGIN_FAILS.clear()  # never grows without bound
            _LOGIN_FAILS[addr] = (_LOGIN_FAILS.get(addr, (0, 0.0))[0] + 1, time.monotonic())
        flash(T('Wrong password.'), 'error')
    return render_template('login.html')


@app.route('/logout')
def logout():
    session.clear(); return redirect(url_for('login'))


@app.route('/password', methods=['GET', 'POST'])
def password():
    if not session.get('auth'): return redirect(url_for('login'))
    s = core.load_settings()
    if request.method == 'POST':
        pw, pw2 = request.form.get('new', ''), request.form.get('new2', '')
        if not s.get('must_change_password') and not core.check_password(s, request.form.get('old')):
            flash(T('Old password is wrong.'), 'error')
        elif len(pw) < 6 or pw == 'admin': flash(T('At least 6 characters and not "admin".'), 'error')
        elif pw != pw2: flash(T('The passwords do not match.'), 'error')
        else:
            core.set_password(s, pw); flash(T('Password changed.'), 'ok'); return redirect(url_for('dashboard'))
    return render_template('password.html', forced=s.get('must_change_password'))


# ---------------------------------------------------------------- dashboard
@app.route('/')
@login_required
def dashboard():
    tab = request.args.get('tab', 'problems')
    if tab in ('queue', 'merged', 'review'):  # these moved to the review list page
        return redirect(url_for('review_page') + {'queue': '#buecher', 'merged': '#reihen', 'review': '#reihen'}[tab])
    res = core.results()
    ign_ = {k for k, v in core.overrides().items() if isinstance(v, dict) and v.get('ignore')}  # F328: 'Ignore' acts now, not after the next scan
    counts = Counter('ignored' if k in ign_ and r.get('status') in PROBLEM_STATUS else r.get('status') for k, r in res.items())
    status_filter = request.args.get('status', '')
    q = (request.args.get('q') or '').lower()
    problems = [dict(r, key=k) for k, r in res.items()
                if r.get('status') in PROBLEM_STATUS and k not in ign_ and (not status_filter or r['status'] == status_filter)
                and (not q or q in (r.get('title') or '').lower() or q in (r.get('author') or '').lower())]
    problems.sort(key=lambda r: (r.get('status') != 'not_found', r.get('title') or ''))
    dec = core.decisions()
    merged = [m for m in core.merges().values() if dec.get(m['id'], {}).get('action') not in ('confirmed', 'undone')]
    merged.sort(key=lambda m: m.get('last_seen', ''), reverse=True)
    rv = core.review()
    queue = core.open_queue()
    res_all = core.results()
    for x in queue: x['res'] = res_all.get(x['key']) or {}  # links to Audible / Goodreads / Hardcover / ABS for comparing
    runs = core.RUNNER.runs()
    last = next((r for r in runs if r['kind'] in ('full', 'series') and r['status'] != 'running'), None)
    gr_note = ''
    tiles = {'books': len(res), 'ok': counts.get('ok', 0), 'problems': sum(counts.get(k, 0) for k in PROBLEM_STATUS),
             'other_edition': counts.get('other_edition', 0), 'not_found': counts.get('not_found', 0),
             'no_ratings_yet': counts.get('no_ratings_yet', 0), 'ignored': counts.get('ignored', 0),
             'merged': len(merged), 'review': len(rv.get('series', [])) + len(rv.get('authors', [])),
             'queue': (lambda q_: len({x.get('key') for x in q_[0]} | {x.get('key') for x in q_[2]}))(core.chain_split(queue)),  # F356: a book once  # F268: as the review list counts (chain's books aside)
             'other': len(rv.get('languages') or []) + len(rv.get('other') or []) + len(rv.get('outliers') or []),  # F129: F128's list too
             'history': core.history_count()}
    sources = core._load_json(os.path.join(core.CONFIG_DIR, 'source_health.json'), {})
    return render_template('dashboard.html', quick_pause=core.quick_pause3609(), sources=sources, tab=tab, tiles=tiles, problems=problems, merged=merged, review=rv, queue=queue,
                           last=last, gr_note=gr_note, grmode=core.GR_BG.status(), status_filter=status_filter, q=q, counts=counts,
                           settings=core.load_settings(), **status_context())


@app.route('/cover/<kind>/<ident>')
@login_required
def cover(kind, ident):
    """Book covers through the web UI (cached): 'abs' = current ABS cover of an item, 'audible' = cover of an Audible product."""
    if kind not in ('abs', 'audible'): abort(404)
    p, mt = core.cover_file(kind, ident, 3600 if kind == 'abs' else 7 * 86400, full=request.args.get('full') == '1')
    if not p: abort(404)
    resp = send_file(p, mimetype=mt or 'image/jpeg'); resp.headers['Cache-Control'] = 'private, max-age=3600'
    return resp


@app.route('/problem/<key>', methods=['GET', 'POST'])
@login_required
def problem(key):
    res = core.results().get(key); other = None
    if not res:  # F3012: e-books and dramas have no entry in results.json
        other = core.other_book(key) or abort(404); res = {'title': other['title'], 'author': other['author'], 'status': ''}
    ov = core.overrides().get(key, {})
    if request.method == 'POST':
        action = request.form.get('action')
        if other and action not in ('ignore', 'unignore', 'scan', 'scan_test'): abort(400)  # an ASIN, a link, ratings: the audiobooks' step only
        if action == 'ignore':
            core.save_override(key, {'ignore': True}); res['status'] = 'ignored'
            flash(T('Book is ignored.'), 'ok'); return redirect(url_for('dashboard'))
        if action == 'unignore':
            core.save_override(key, {'ignore': False}); flash(T('No longer ignored.'), 'ok')
            return redirect(url_for('problem', key=key))
        if action in ('scan', 'scan_test'):  # scan only this book (real or test run), no ABS backup for one book
            run_id, err = core.RUNNER.start('item', dry_run=(action == 'scan_test'), only_items=[key],
                                            label=f"{'Test run' if action == 'scan_test' else 'Scan'}: {res.get('title')}", run_settings={'ABS_BACKUP': False})
            if err: flash(T(err), 'error'); return redirect(url_for('problem', key=key))
            return redirect(url_for('run_view', run_id=run_id, back=key))
        if action == 'remove_ratings':
            rm = [src for src in ('audible', 'goodreads', 'hardcover') if request.form.get(f'rm_{src}') == 'on']
            if not rm: flash(T('Please choose at least one source.'), 'error'); return redirect(url_for('problem', key=key))
            run_id, err = core.RUNNER.start('item', dry_run=False, only_items=[key], label=f"Remove ratings ({', '.join(rm)}): {res.get('title')}",
                                            run_settings={'REMOVE_RATINGS': ','.join(rm), 'ABS_BACKUP': False})
            if err: flash(T(err), 'error'); return redirect(url_for('problem', key=key))
            return redirect(url_for('run_view', run_id=run_id, back=key))
        data = {}
        for field in ('smart', 'asin', 'goodreads', 'hardcover'):
            val = (request.form.get(field) or '').strip()
            if not val: continue
            parsed = core.parse_fix_input(val)
            if parsed.get('error'): flash(f"{val}: {T(parsed['error'])}", 'error'); return redirect(url_for('problem', key=key))
            data.update({k: v for k, v in parsed.items() if k in ('asin', 'goodreads', 'hardcover')})
        if not data and action != 'retry':
            flash(T('Please enter an ASIN or a link.'), 'error'); return redirect(url_for('problem', key=key))
        if not data and action == 'retry':  # F189 (parallel review 2026-12-02): a tested wrong ASIN / link stayed for good - 'without override' drops it
            core.save_override(key, {'asin': '', 'goodreads': '', 'hardcover': '', 'identity': '', 'test': ''})
        if data:
            # F238/F255: 'test run first' keeps the entered values APART ('test') - only test runs use them; the book's real override
            # (a manual ASIN, ignore, identity) stays as it is. 'apply' makes them the real override and drops the test values
            if action == 'test': core.save_override(key, {'test': data})
            else: core.save_override(key, dict(data, test=''))
        run_id, err = core.RUNNER.start('item', dry_run=(action == 'test'), only_items=[key],
                                        label=f"Single book: {res.get('title')}", run_settings={'ABS_BACKUP': False})
        if err and action != 'test' and (data or action == 'retry'):
            # F547 (round 84): the override is saved - like F116/F117 the book waits for the running scan (the next normal scan only
            # takes due books, ~100 days later)
            core.pend_items([key])
            flash(T('Saved - written after the running scan.'), 'ok'); return redirect(url_for('problem', key=key))
        if err: flash(T(err), 'error'); return redirect(url_for('problem', key=key))
        return redirect(url_for('run_view', run_id=run_id, back=key))
    if other: return render_template('other_book.html', key=key, r=other, ov=ov, changes=core.book_changes(key))  # F3012
    detail, locks, _it = core.book_detail(key, res.get('domain'))
    return render_template('problem.html', key=key, r=res, ov=ov, changes=core.book_changes(key), detail=detail, locks=locks, years=core.AY.years(core.CONFIG_DIR, key))


@app.route('/book/<key>/field/<field>/<action>', methods=['POST'])
@login_required
def book_field(key, field, action):
    """Book page: take Audible's value for ONE field right away (abs_apply: journal, undo, no backup), or lock / unlock the field."""
    if field not in core.DETAIL_FIELDS: abort(400)
    rows, _locks, it = core.book_detail(key)
    row = next((x for x in rows or [] if x['field'] == field), None)
    if not row: abort(404)
    if action in ('lock', 'unlock'):
        ok = core.set_lock(key, row['lock'], action == 'lock')
        flash(T('Locked: the script never changes this field.') if action == 'lock' and ok else T('Unlocked.') if ok else T('ABS not reachable.'), 'ok' if ok else 'error')
        return redirect(url_for('problem', key=key) + '#detail')
    if action != 'apply' or not row['can_apply']: abort(400)
    new = row['aud']
    if field == 'authors': new = [{'name': n} for n in new]
    if field == 'description': new = core.keep_rating_block(row['abs'], new)  # F245: the rating block stayed gone for up to REFRESH_DAYS
    old = row['abs'] if field not in ('authors',) else [{'name': n} for n in row['abs'] or []]
    rid = 'book-' + datetime.now().strftime('%Y%m%d-%H%M%S-%f')  # F137: unique per click (two clicks in one second shared one file)
    os.makedirs(core.REPORT_DIR, exist_ok=True)
    with open(os.path.join(core.REPORT_DIR, f'planned_changes_{rid}.jsonl'), 'w', encoding='utf-8') as f:
        f.write(json.dumps({'run': rid, 'ts': datetime.now().isoformat(timespec='seconds'), 'item': key.split('_', 1)[-1], 'key': key,
                            'title': ((it.get('media') or {}).get('metadata') or {}).get('title'), 'field': field, 'old': old, 'new': new,
                            'source': 'book_page', 'dry_run': True}, ensure_ascii=False) + '\n')
    new_id, err = core.RUNNER.start('apply', undo_args=['--run', rid, '--apply'], label=f"{field} from Audible: {it.get('media', {}).get('metadata', {}).get('title')}",
                                    run_settings={'ABS_BACKUP': False})
    if err: flash(T(err), 'error'); return redirect(url_for('problem', key=key) + '#detail')
    return redirect(url_for('run_view', run_id=new_id, back=key))


@app.route('/run/<run_id>/apply', methods=['POST'])
@login_required
def run_apply(run_id):
    """Apply the planned changes of a dry run: 'check' only compares with ABS, 'apply' writes (abs_apply.py)."""
    run = core.RUNNER.get(run_id) or abort(404)
    if not run.get('dry_run') or run.get('kind') not in ('full', 'item', 'chapters') or not re.fullmatch(r'[\w-]+', run_id): abort(400)
    really = request.form.get('mode') == 'apply'
    args = ['--run', run_id] + (['--apply'] if really else [])
    ids = request.form.getlist('sel')
    if request.form.get('selection') == '1':  # from the review page: only the ticked changes
        nums = sorted({int(x) for x in ids if x.isdigit()})
        if not nums: flash(T('Nothing selected.'), 'error'); return redirect(url_for('run_review', run_id=run_id))
        sel_path = os.path.join(core.REPORT_DIR, f'apply_select_{run_id}.json')
        core._save_json(sel_path, nums)
        args += ['--select', sel_path]
    n = f" ({len(ids)} selected)" if request.form.get('selection') == '1' else ''
    new_id, err = core.RUNNER.start('apply', undo_args=args, label=f"{'Apply test run' if really else 'Check test run'}{n}: {run.get('label')} ({run_id})")
    if err: flash(T(err), 'error'); return redirect(url_for('run_view', run_id=run_id))
    return redirect(url_for('run_view', run_id=new_id))


RISKY = {'asin': 'ASIN', 'title': 'Titel', 'language': 'Sprache', 'series': 'Reihe', 'authors': 'Autoren', 'isbn': 'ISBN'}
LANG_CODES = {'eng': 'english', 'en': 'english', 'ger': 'german', 'deu': 'german', 'de': 'german', 'fre': 'french', 'fra': 'french', 'fr': 'french',
              'spa': 'spanish', 'es': 'spanish', 'ita': 'italian', 'it': 'italian', 'jpn': 'japanese', 'ja': 'japanese'}


def _lang(v): v = str(v or '').strip().lower(); return LANG_CODES.get(v, v)


@app.route('/run/<run_id>/review')
@login_required
def run_review(run_id):
    """Review page of a dry run: planned changes grouped by field, risky ones first, checkboxes for applying a selection."""
    run = core.RUNNER.get(run_id) or abort(404)
    if not run.get('dry_run') or not re.fullmatch(r'[\w-]+', run_id): abort(400)
    q, only = request.args.get('q', '').lower(), request.args.get('field', '')
    plan = []
    try:
        with open(os.path.join(core.REPORT_DIR, f'planned_changes_{run_id}.jsonl'), encoding='utf-8', errors='replace') as f:
            for n, l in enumerate(f):
                if not l.strip(): continue
                # F543 (round 78): a torn line (killed mid-write) gave HTTP 500 - skipped; n stays the line number (abs_apply --select)
                try: e = json.loads(l)
                except ValueError: continue
                if not isinstance(e, dict) or 'field' not in e: continue
                e['n'] = n
                # risky = can change WHICH book the entry points to or what it is called (CLAUDE.md "riskant")
                e['risky'] = e['field'] in RISKY and not (e['field'] == 'isbn' and not e.get('old')) and not (e['field'] == 'series' and e.get('old'))
                if e['field'] == 'language': e['risky'] = bool(e.get('old')) and _lang(e.get('old')) != _lang(e.get('new'))  # 'eng' -> 'English' is no change
                if (q and q not in (e.get('title') or '').lower()) or (only and e['field'] != only): continue
                plan.append(e)
    except OSError: abort(404)
    groups = {}
    for e in plan: groups.setdefault(e['field'], []).append(e)
    order = sorted(groups, key=lambda f: (f not in RISKY, -len(groups[f])))
    return render_template('run_review.html', run=run, groups=[(f, groups[f]) for f in order], q=q, field=only,
                           risky=[e for e in plan if e['risky']], total=len(plan), risky_labels=RISKY)


@app.route('/history')
@login_required
def history():
    return render_template('history.html', runs=core.history())


@app.route('/history/search', methods=['GET', 'POST'])
@login_required
def history_search():
    """All written changes, filtered; 'undo all shown' undoes exactly the listed entries (abs_undo --ids-file)."""
    a = request.values
    q, field, source, since, until = a.get('q', ''), a.get('field', ''), a.get('source', ''), a.get('since', ''), a.get('until', '')
    if request.method == 'POST':
        # F510 (review 2026-12-06): the page posts the ids it SHOWED - re-running the search at click time also undid newer matches
        # and skipped shown ones beyond the 500 newest; already undone ids are left out
        try: posted = json.loads(request.form.get('ids') or 'null')
        except ValueError: abort(400)
        if not isinstance(posted, list) or not all(isinstance(x, str) for x in posted):
            flash(T('The page was out of date - nothing was undone. Please check the list and try again.'), 'error')
            return redirect(url_for('history_search', **{k: v for k, v in a.items() if k in ('q', 'field', 'source', 'since', 'until')}))
        undone_ = core._undone_ids()
        ids = list(dict.fromkeys(x for x in posted if x not in undone_))
        if not ids: flash(T('Nothing to undo.'), 'ok'); return redirect(url_for('history_search', **{k: v for k, v in a.items() if k in ('q', 'field', 'source', 'since', 'until')}))
        p = os.path.join(core.REPORT_DIR, f"undo_ids_{datetime.now():%Y%m%d-%H%M%S}.json")
        os.makedirs(core.REPORT_DIR, exist_ok=True); core._save_json(p, ids)
        run_id_u, err = core.RUNNER.start('undo', undo_args=['--ids-file', p, '--apply'], label=f"Undo: {len(ids)} changes (search)")
        if err: flash(T(err), 'error'); return redirect(url_for('history_search'))
        return redirect(url_for('run_view', run_id=run_id_u))
    entries, total = core.history_search(q, field, source, since, until)
    return render_template('history_search.html', entries=entries, total=total, q=q, field=field, source=source, since=since, until=until,
                           fields=['asin', 'title', 'subtitle', 'authors', 'narrators', 'series', 'language', 'genres', 'publisher', 'publishedYear', 'isbn', 'cover', 'description', 'explicit', 'abridged'])


@app.route('/history/<run_id>')
@login_required
def history_run(run_id):
    q, field = request.args.get('q', ''), request.args.get('field', '')
    all_ = core.history_entries(run_id)  # F199: the journal (100+ MB) read once per view, not twice
    entries = [e for e in all_ if (not q or q.lower() in (e.get('title') or '').lower()) and (not field or e.get('field') == field)]
    fields = sorted({e.get('field') for e in all_})
    return render_template('history_run.html', run_id=run_id, entries=entries, q=q, field=field, fields=fields)


@app.route('/history/<run_id>/undo', methods=['POST'])
@login_required
def history_undo(run_id):
    """Undo a whole run, one book of it, or one field of one book - always through abs_undo.py (journaled in undone.jsonl)."""
    item, field = request.form.get('item', ''), request.form.get('field', '')
    if not re.fullmatch(r'[\w-]+', run_id) or (item and not re.fullmatch(r'[\w-]+', item)) or (field and not re.fullmatch(r'\w+', field)):
        abort(400)
    args = ['--run', run_id] + (['--item', item] if item else []) + (['--field', field] if field else []) + ['--apply']
    what = request.form.get('label') or ('whole scan ' + run_id)
    run_id_u, err = core.RUNNER.start('undo', undo_args=args, label=f"Undo: {what}")
    if err: flash(T(err), 'error'); return redirect(url_for('history_run', run_id=run_id))
    return redirect(url_for('run_view', run_id=run_id_u))




@app.route('/review')
@login_required
def review_page():
    """The ONE review list (left menu): books (ASIN/title/Hardcover proposals), series, authors, other (duplicates)."""
    dec = core.decisions()
    merged = [m for m in core.merges().values() if dec.get(m['id'], {}).get('action') not in ('confirmed', 'undone')]
    merged.sort(key=lambda m: m.get('last_seen', ''), reverse=True)
    rv = core.review()
    queue, chain_busy, chain_gave_up = core.chain_split(core.open_queue())
    res_all = core.results()
    for x in queue: x['res'] = res_all.get(x['key']) or {}; x['explain'] = explain_entry(x, res_all)
    rep = core._load_json(os.path.join(core.REPORT_DIR, 'library_report.json'), {})
    # user 2026-11-24: groups marked 'intended' in 'Other' stay hidden (?hidden=1 shows them, to show them again)
    hid, show_hidden = core.other_hidden(), bool(request.args.get('hidden'))
    same_ = [[a, v, verdict, core.other_group_id('asin', a, v)] for a, v, verdict in core.same_asin_groups(core.load_settings())]
    dups_ = [dict(d, gid=core.other_group_id('dup', d)) for d in rep.get('duplicate_recordings') or []]
    n_hidden = sum(1 for g in same_ if g[3] in hid) + sum(1 for d in dups_ if d['gid'] in hid)
    same_ = [g for g in same_ if (g[3] in hid) == show_hidden]
    dups_ = [d for d in dups_ if (d['gid'] in hid) == show_hidden]
    # user 2026-11-09: automatic merges are safe by rule and are in the History (with undo) - not shown here again
    secs = {
        'buecher': {'label': T('Books'), 'entries': queue, 'chain_busy': chain_busy, 'chain_gave_up': chain_gave_up, 'auto_closed': core.auto_closed()},
        'reihen': {'label': T('Series'), 'review': rv.get('series') or []},
        'autoren': {'label': T('Authors'), 'review': rv.get('authors') or []},
        'sonstiges': {'label': T('Other'), 'dups': dups_, 'same_asin': same_, 'foreign': rv.get('other') or [], 'hidden_n': n_hidden, 'show_hidden': show_hidden,
                      'languages': rv.get('languages') or [], 'outliers': rv.get('outliers') or [],
                      'lang_choices': [x.strip() for x in str(core.load_settings().get('BOOK_LANGUAGES') or 'English, German').split(',') if x.strip()]},
    }
    counts = {'buecher': len({x.get('key') for x in queue} | {x.get('key') for x in chain_gave_up}),  # F356: a book once (F358: the comment had swallowed the next keys)
              'reihen': len(secs['reihen']['review']), 'autoren': len(secs['autoren']['review']),
              'sonstiges': len(secs['sonstiges']['foreign']) + len(secs['sonstiges']['dups']) + len(secs['sonstiges']['same_asin']) + len(secs['sonstiges']['languages']) + len(secs['sonstiges']['outliers'])}
    return render_template('review.html', secs=secs, counts=counts, generated=rv.get('generated'))


def explain_entry(x, res_all):
    """Review list (user 2026-11-09: 'entries are very unclear'): what was found, why it is not done automatically, what Apply does."""
    kind, cand, reason = x.get('kind'), x.get('candidate') or '', str(x.get('reason') or '')
    ctx = (x.get('ctx') or {}).get('cand') or {}
    owner = next((r.get('title') for k, r in res_all.items() if cand and r.get('asin') == cand and k != x.get('key')), None)
    if kind == 'asin' and reason.startswith('ASIN already belongs'):
        what = T('Audible suggests the ASIN %(a)s for this book, but "%(o)s" in your library already has it.', a=cand, o=owner or '?')
        why = T('One ASIN belongs to one recording: either one of the two books is a duplicate, or one of them has the wrong ASIN.')
    elif kind == 'asin' and reason.startswith('runtime (to the minute) and narrator match'):
        what = T('Audible has a recording with the same runtime and the same narrator, but under the title "%(t)s".', t=ctx.get('title') or cand)
        why = T('Title and author differ too much for an automatic change. It can be the same audiobook under another title - or another book. Compare below.')
        if owner: why += ' ' + T('Note: "%(o)s" in your library already has this ASIN - this book may be a second copy of it.', o=owner)
    elif kind == 'asin' and reason.startswith('weak evidence'):  # F1119: what is proven and what is missing
        ev, names = set(x.get('evidence') or []), {'title': T('Title'), 'author': T('Author'), 'narrator': T('Narrator'), 'runtime': T('Runtime')}
        what = T('Audible suggests the ASIN %(a)s.', a=cand)
        why = T('It is very probably this recording. The same: %(e)s. Not proven: %(m)s. Listen to the first minute and compare it with the Audible page.',
                e=', '.join(v for k, v in names.items() if k in ev) or '-', m=', '.join(v for k, v in names.items() if k not in ev) or '-')
    elif kind == 'asin':
        what, why = T('Audible suggests the ASIN %(a)s.', a=cand), reason
    elif kind == 'hardcover':
        what = T('A Hardcover page was found for the rating, but it does not match the Audible book well enough.')
        m_ = re.search(r'title ([\d.]+), author (\S+?)\)', reason)
        why = T('Hardcover lists it under another title than Audible (titles agree to %(p)s %%; author: %(a)s). Open both links and check that it is the same book.',
                p=round(float(m_.group(1)) * 100), a={'✓': T('same'), '✗': T('different')}.get(m_.group(2), T('unknown'))) if m_ else reason
    elif kind == 'series':
        what, why = T('Series "%(s)s" looks wrong for this book.', s=cand), reason
    elif kind == 'chapters' and (cand == 'replaced_file' or 'chapters sit at only' in reason):  # F630: the book HAS chapters, they no longer fit
        m_ = re.search(r'its (\d+) chapters? sit at only (\d+)\s?%', reason)
        what = T('The audio file was replaced; its %(n)s chapters no longer fit the new file (only %(p)s %% sit on its pauses).',
                 n=m_.group(1) if m_ else '?', p=m_.group(2) if m_ else '?')
        why = T("The chapters still belong to the old file, so they now start in the middle of sentences. Audible's chapter list does not fit the new file either, so nothing was changed automatically. In ABS: Edit > Chapters - shift or set the chapters to the new file and check them.")
    elif kind == 'chapters' and cand.startswith('past the end'):  # F1140
        what = T('The chapters of this book run past the end of its audio file.')
        why = T("They were made for another file. Neither Audible's list nor the file's own marks fit its pauses, so nothing was changed automatically. In ABS: Edit > Chapters.")
    elif kind == 'chapters':
        what = T('This book has no chapters.')
        why = T("Audible's chapters could not be matched to the file reliably, so none were set. In ABS: Edit > Chapters > look up chapters, and check them.")
    elif kind == 'incomplete':
        what = T('The audio file seems to lack about %(m)s minutes.', m=cand)
        why = T("Its chapters and Audible's runtime of the same book are longer than the file - an incomplete download or another (shorter) edition. Check the end of the book.")
    elif kind == 'tmpfile':
        what = T('A temporary file lies next to the real audio file: %(f)s', f=cand)
        why = T('A copy left over from an interrupted conversion or embedding. It is excluded from playback. It can be the only whole copy: delete it only when the book itself plays to the end.')
    elif kind == 'duplicate_file':  # F168
        what = T('ABS lists the same audio file twice: %(f)s', f=cand)
        why = T('A known ABS scan glitch after a folder move: ABS shows twice the length. The file itself is fine; the script counts it once.')
    elif kind == 'nested':
        what = T("Other book folders lie inside this book's folder: %(f)s", f=cand)
        why = T('ABS counts their audio as part of this book (wrong length). Move them next to this folder, or delete them if they are copies.')
    elif kind == 'too_long':
        what = T("The audio is %(m)s minutes longer than Audible's edition.", m=cand)
        why = T('The content may be in the file twice, or it is a collection or another edition. Listen to the middle and the end of the file.')
    elif kind == 'moved':
        ev = x.get('evidence') or []
        what = T('ABS gave the newly added folder "%(n)s" the entry of another book ("%(t)s", folder "%(o)s").', n=cand, t=x.get('title') or '?', o=ev[0] if ev else '?')
        why = T('All data shown belongs to the other book; the script leaves it alone. Set the right ASIN as "another book" on the book page.')
    elif kind == 'missing':  # F900
        what = T('Still empty one day after the import: %(f)s', f=', '.join(T(f.capitalize()) for f in reason.split(': ')[-1].split(', ')))
        why = T('No source had it so far. Add it in ABS if you know it; the entry goes by itself as soon as it is filled.')
    elif kind == 'empty_entry':  # F1130
        x_ = [str(v) for v in (x.get('ctx') or {}).get('x') or []] + ['', '']
        at_ = {'progress': 1, 'collection': 1}.get(cand, 0); at_ = T('The same book stands at: %(p)s', p=x_[at_]) if x_[at_] and cand not in ('folder', 'hidden', 'mass', 'users', 'refused') else ''
        what = T('The folder of this book is there, ABS still calls it missing.') if cand in ('folder', 'hidden') else T('The folder of this book is gone, only its empty entry is left in ABS.')
        why = {'progress': T('It was not removed: %(u)s would lose the reading or listening progress. Set the progress at the other entry of the book, then this one goes by itself; or delete it in ABS.', u=x_[0]),
               'collection': T('It was not removed: it is in %(u)s. Put the other entry of the book there, then this one goes by itself; or delete it in ABS.', u=x_[0]),
               'several': T('Your own values belong to one of several entries of this book, the tool cannot tell which one. Delete the empty entry in ABS when they are right.'),
               'values': T('Your own values could not be written to the other entry of the book. The tool tries it again.'),
               'file': T('It was a single file without a folder of its own. ABS cannot check that: please delete the entry in ABS.'),
               'folder': T('Please look into the folder: %(p)s', p=x_[0]), 'hidden': T('It lies in the folder of another book, ABS takes both for one: %(p)s', p=x_[0]),
               'refused': T('The ABS access of the tool may not delete entries: give its user the right to delete, or delete the entry in ABS.'),
               'users': T('The tool cannot read the progress of all users: its ABS access needs an administrator. Nothing is removed until then.'),
               'mass': T('%(n)s books of this library have no folder and stand nowhere else. Perhaps a disk is not there. Nothing is removed until fewer are missing.', n=x_[0])}.get(cand, reason)
        why = f'{why} {at_}'.strip()
    elif kind == 'brake':  # F922
        c_ = x.get('ctx') or {}
        what = T('The rule "%(r)s" wants to change the field "%(f)s" of %(n)s more books (%(l)s were changed already, stopped %(s)s).', r=c_.get('source'), f=T({'*': 'all fields', 'publishedYear': 'Year', 'asin': 'ASIN', 'isbn': 'ISBN'}.get(c_.get('field')) or str(c_.get('field')).capitalize()), n=c_.get('n'), l=c_.get('limit'), s=c_.get('since'))
        why = T('That is far more than usual, so the rest was stopped: a source may deliver nonsense or a rule may be wrong. Examples: %(e)s', e='; '.join(c_.get('ex') or []))
    elif kind == 'authors':
        what = T('Audible names %(a)s as author(s) of exactly this recording (same runtime and narrator).', a=cand)
        why = reason + ' ' + T('A person is never replaced automatically (pen names, editors, translations).')
    elif kind == 'narrators':  # F1280
        what, why = T('The recording itself names %(a)s as narrator(s).', a=cand), reason
    else:
        what, why = T('Suggestion: %(c)s', c=cand), reason
    does = {'asin': T('Apply: the ASIN is written right away (one scan of this book, locked). Discard: the book stays as it is and is not suggested again.'),
            'hardcover': T('Apply: this Hardcover page is used for the rating right away. Discard: no Hardcover rating for this book.'),
            'title': T('Apply: the title is written right away (can be undone). Discard: the title stays.'),
            'isbn': T('Apply: the ISBN is written right away (can be undone). Discard: the ISBN stays.'),
            'brake': T('Apply: the changes are right - the next scans write them. Discard: they stay held back for 30 days; the ones already written can be undone in the history. Without an answer they are dropped after 7 days.'),
            'narrators': T('Apply: these narrators are written right away (can be undone). Discard: the narrators stay.'),
            'authors': T("Apply: Audible's authors are written right away (can be undone). Discard: the authors stay.")}.get(kind, T('Discard: the book stays as it is.'))
    return {'what': what, 'why': why, 'does': does}


@app.route('/merged/<path:mid>/<action>', methods=['POST'])
@login_required
def merged_action(mid, action):
    m = core.merges().get(mid)
    if not m: abort(404)
    if action == 'confirm':
        core.set_decision(mid, 'confirmed'); flash(T("'%(a)s' → '%(b)s' confirmed.", a=m['member'], b=m['target']), 'ok')
        return redirect(url_for('review_page') + ('#autoren' if m['kind'] == 'author' else '#reihen'))
    if action == 'undo':
        core.set_decision(mid, 'undone')
        if m['kind'] == 'series': core.remove_alias(m['lib'], m['member'])
        if m.get('status') == 'applied':
            job_ = {'undo_args': ['--merge-id', mid, '--apply'], 'label': f"{T('Undo')}: {m['member']} → {m['target']}"}
            run_id, err = core.RUNNER.start('undo', **job_)
            if err:  # F118: 'undone' is saved (no merge again) - the undo itself waits for the running scan instead of being lost
                core.pend_job('undo', job_)
                flash(T('Saved. A scan is running right now: it is written for this book with the next scan.'), 'ok')
                return redirect(url_for('review_page') + ('#autoren' if m['kind'] == 'author' else '#reihen'))
            return redirect(url_for('run_view', run_id=run_id))
        flash(T('Merge discarded (it was only planned).'), 'ok')
    return redirect(url_for('review_page') + ('#autoren' if m['kind'] == 'author' else '#reihen'))


@app.route('/queue-bulk/<kind>/<action>', methods=['POST'])
@login_required
def queue_bulk(kind, action):
    """Review list: the same decision for every open entry of one kind. Accept only where it is a saved override (ASIN, Hardcover link:
    written / used with the next scan, can be checked per book before); Discard for every kind."""
    if action not in ('accept', 'reject') or (action == 'accept' and kind not in ('asin', 'hardcover')): abort(400)
    items = [x for x in core.open_queue() if x.get('kind') == kind]
    for x in items:
        if action == 'accept' and x.get('candidate'): core.save_override(x['key'], {kind: x['candidate']})
        core.set_queue_decision(x['id'], action)
    if action == 'accept' and items:  # written right away: one real scan of exactly these books
        new_id, err = core.RUNNER.start('item', dry_run=False, only_items=[x['key'] for x in items], label=f"{len(items)} × {kind} from the review list",
                                        run_settings={'ABS_BACKUP': False})
        if not err: return redirect(url_for('run_view', run_id=new_id))
        core.pend_items([x['key'] for x in items])  # F116: started by the scheduler once the running scan is done
        flash(T('Saved. A scan is running right now: it is written for this book with the next scan.'), 'ok'); return redirect(url_for('review_page') + '#buecher')
    flash(T('%(n)s entries done.', n=len(items)), 'ok')
    return redirect(url_for('review_page') + '#buecher')


def _queue_process(accept, reject):
    """Accept and discard review entries in ONE go (user 2026-11-24: mark the whole list, then process it). Discard: the book stays as
    it is. Accept: ASIN/Hardcover overrides are saved and ONE real scan of these books writes them; title/ISBN/authors are written by
    abs_apply.py (value check against ABS, journal, undo) - both jobs one after the other. Nothing is changed while a scan runs."""
    if accept and core.RUNNER.running():
        flash(T('A scan is running right now - nothing was changed. Your marks are kept; process them when it is done.'), 'error')
        return redirect(url_for('review_page') + '#buecher')
    planned, keys, bad, cant_, unread_ = [], [], [], 0, 0
    for x in reject: core.set_queue_decision(x['id'], 'reject')
    for x in accept:
        # F190 (parallel review 2026-12-02): 'apply' on a kind nothing writes (chapters, incomplete, description, ...) silently took the entry
        # off the list for good - it stays open (only 'discard' removes it)
        if x.get('kind') == 'brake': core.set_queue_decision(x['id'], 'accept'); continue  # F922: the next run reads the decision
        if not x.get('candidate') or x.get('kind') not in ('asin', 'hardcover', 'title', 'authors', 'narrators', 'isbn'):
            cant_ += 1; continue
        if x.get('candidate'):
            if x.get('kind') in ('asin', 'hardcover'):
                ov_ = {x['kind']: x['candidate']}
                if x['kind'] == 'asin' and (str(x.get('reason') or '').startswith('runtime (to the minute) and narrator match') or 'author differs' in str(x.get('reason') or '')):
                    ov_['identity'] = True
                core.save_override(x['key'], ov_); keys.append(x['key'])
            elif x.get('kind') in ('title', 'authors', 'narrators', 'isbn'):
                if x['kind'] == 'isbn' and not core.isbn_valid(x['candidate']): bad.append(x['candidate']); continue
                iid = x['key'].split('_', 1)[1]
                try: old = ((core.abs_get(core.load_settings(), f'/api/items/{iid}').json().get('media') or {}).get('metadata') or {}).get(x['kind'])
                except Exception:  # F191: ABS not readable - the entry stays open (a plan with old=None was skipped as 'conflict')
                    unread_ += 1; continue
                # (F241: the current ABS title read above is the 'old' value - the queue's stored title goes stale)
                new = [{'name': n} for n in core.review_authors(x)] if x['kind'] == 'authors' else core.review_authors(x, 'narrators') if x['kind'] == 'narrators' else x['candidate']  # F511: 'Robert Downey, Jr.' is one author
                planned.append({'item': iid, 'key': x['key'], 'title': x.get('title'), 'field': x['kind'], 'old': old, 'new': new, 'qid': x['id']})  # F329: qid
        core.set_queue_decision(x['id'], 'accept')
    if bad: flash(T('%(c)s is no valid ISBN - nothing written.', c=', '.join(bad)), 'error')
    if cant_: flash(T('%(n)s entries cannot be applied automatically (fix them in ABS or discard them) - they stay on the list.', n=cant_), 'error')
    if unread_: flash(T('ABS not reachable: %(n)s entries stay on the list - process them again later.', n=unread_), 'error')
    jobs = []
    if planned:
        rid = 'review-' + datetime.now().strftime('%Y%m%d-%H%M%S-%f')  # F137
        os.makedirs(core.REPORT_DIR, exist_ok=True)
        with open(os.path.join(core.REPORT_DIR, f'planned_changes_{rid}.jsonl'), 'w', encoding='utf-8') as f:
            for p in planned: f.write(json.dumps(dict(p, run=rid, ts=datetime.now().isoformat(timespec='seconds'), source='review_list', dry_run=True), ensure_ascii=False) + '\n')
        jobs.append(('apply', {'undo_args': ['--run', rid, '--apply'], 'label': f"{len(planned)} × from the review list", 'run_settings': {'ABS_BACKUP': False}}))
    if keys:
        jobs.append(('item', {'dry_run': False, 'only_items': keys, 'label': f"{len(keys)} × ASIN/Hardcover from the review list", 'run_settings': {'ABS_BACKUP': False}}))
    if jobs:
        new_id, err = core.RUNNER.start(jobs[0][0], after=jobs[1:], **jobs[0][1])
        if not err: return redirect(url_for('run_view', run_id=new_id))
        for k_, kw_ in jobs: core.pend_job(k_, kw_)  # F117: the decisions are saved - the jobs wait for the running scan
        flash(T('Saved. A scan is running right now: it is written for this book with the next scan.'), 'ok')
    else: flash(T('%(n)s entries done.', n=len(accept) + len(reject)), 'ok')
    return redirect(url_for('review_page') + '#buecher')


def _ids(field):
    try: v = json.loads(request.form.get(field) or '[]')
    except ValueError: abort(400)
    return {str(x) for x in v} if isinstance(v, list) else set()


@app.route('/queue-decide', methods=['POST'])
@login_required
def queue_decide():
    """Review list: process all marked entries at once (JSON lists of ids - an id may contain commas: 'authors|key|A, B')."""
    acc, rej = _ids('accept'), _ids('reject')
    q = core.open_queue()
    return _queue_process([x for x in q if x['id'] in acc], [x for x in q if x['id'] in rej - acc])


@app.route('/queue-selected/<action>', methods=['POST'])
@login_required
def queue_selected(action):
    """Older form: one decision for several entries (comma separated ids)."""
    if action not in ('accept', 'reject'): abort(400)
    ids = set((request.form.get('ids') or '').split(','))
    items = [x for x in core.open_queue() if x['id'] in ids]
    return _queue_process(items, []) if action == 'accept' else _queue_process([], items)


@app.route('/other-hide', methods=['POST'])
@login_required
def other_hide():
    """'Other' section (user 2026-11-24, The Wandering Inn + Rewrite share one ASIN on purpose): hide a group for good. The id holds
    the books of the group - a new book with that ASIN shows it again. 'show' undoes it."""
    gid = request.form.get('gid') or ''
    if not re.fullmatch(r'(asin|dup)\|.{1,4000}', gid, re.S): abort(400)
    core.set_other_hidden(gid, request.form.get('label') or '', request.form.get('show') != '1')
    flash(T('Shown again.') if request.form.get('show') == '1' else T('Hidden. It comes back only when the group changes.'), 'ok')
    return redirect(url_for('review_page', hidden=request.form.get('back_hidden') or None) + '#sonstiges')


@app.route('/queue/<path:qid>/<action>', methods=['POST'])
@login_required
def queue_action(qid, action):
    """Prüfliste: accept = take the proposal, reject = keep the book as it is (the script does not propose it again)."""
    if action not in ('accept', 'reject'): abort(400)
    item = next((x for x in core.open_queue() if x['id'] == qid), None)
    if not item: abort(404)
    if action == 'accept' and item.get('kind') in ('asin', 'hardcover') and item.get('candidate'):
        # user 2026-11-09: applied RIGHT AWAY - the override is saved and a real scan of just this book writes it (ASIN, metadata, ratings)
        ov_ = {item['kind']: item['candidate']}
        cand_ = ((item.get('ctx') or {}).get('cand') or {})
        if item['kind'] == 'asin' and (str(item.get('reason') or '').startswith('runtime (to the minute) and narrator match') or 'author differs' in str(item.get('reason') or '')):
            ov_['identity'] = True  # the confirmed ASIN is ANOTHER book: title, authors, series, narrators come from Audible
        core.save_override(item['key'], ov_)
        core.set_queue_decision(qid, action)
        new_id, err = core.RUNNER.start('item', dry_run=False, only_items=[item['key']], label=f"{'ASIN' if item['kind'] == 'asin' else 'Hardcover'} from the review list: {item.get('title')}",
                                        run_settings={'ABS_BACKUP': False})
        if err:
            core.pend_items([item['key']])  # F116: started by the scheduler once the running scan is done
            flash(T('Saved. A scan is running right now: it is written for this book with the next scan.'), 'ok'); return redirect(url_for('review_page') + '#buecher')
        return redirect(url_for('run_view', run_id=new_id))
    elif action == 'accept' and item.get('kind') in ('title', 'isbn', 'authors', 'narrators') and item.get('candidate'):
        # write through abs_apply.py (value check against ABS, journal, undo) - no new Audible request
        field = item['kind']
        rid = 'review-' + datetime.now().strftime('%Y%m%d-%H%M%S-%f')  # F137
        iid = item['key'].split('_', 1)[1]
        if field == 'isbn':
            if not core.isbn_valid(item['candidate']):
                flash(T('%(c)s is no valid ISBN - nothing written.', c=item['candidate']), 'error'); return redirect(url_for('review_page') + '#buecher')
            try: old = ((core.abs_get(core.load_settings(), f'/api/items/{iid}').json().get('media') or {}).get('metadata') or {}).get('isbn')
            except Exception: flash(T('ABS not reachable.'), 'error'); return redirect(url_for('review_page') + '#buecher')
        elif field in ('authors', 'narrators'):
            try: old = ((core.abs_get(core.load_settings(), f'/api/items/{iid}').json().get('media') or {}).get('metadata') or {}).get(field)
            except Exception: flash(T('ABS not reachable.'), 'error'); return redirect(url_for('review_page') + '#buecher')
            item = dict(item, candidate=[{'name': n} for n in core.review_authors(item)] if field == 'authors' else core.review_authors(item, field))  # F511: ctx list / suffix-safe split
        else:  # F479 (round 39): the CURRENT ABS title like _queue_process (F241) - the stored one made abs_apply skip it as a conflict
            try: old = ((core.abs_get(core.load_settings(), f'/api/items/{iid}').json().get('media') or {}).get('metadata') or {}).get('title')
            except Exception: flash(T('ABS not reachable.'), 'error'); return redirect(url_for('review_page') + '#buecher')
        os.makedirs(core.REPORT_DIR, exist_ok=True)
        with open(os.path.join(core.REPORT_DIR, f'planned_changes_{rid}.jsonl'), 'w', encoding='utf-8') as f:
            f.write(json.dumps({'run': rid, 'ts': datetime.now().isoformat(timespec='seconds'), 'item': iid, 'key': item['key'], 'title': item.get('title'),
                                'field': field, 'old': old, 'new': item['candidate'], 'source': 'review_list', 'dry_run': True}, ensure_ascii=False) + '\n')
        core.set_queue_decision(qid, action)
        job_ = {'undo_args': ['--run', rid, '--apply'], 'label': f"{field.capitalize()} from the review list: {item.get('title')}",
                'run_settings': {'ABS_BACKUP': False}}  # the user checked it himself: no 3-minute ABS backup (undo stays possible)
        new_id, err = core.RUNNER.start('apply', **job_)
        if err:  # F117: the decision is saved - the change waits for the running scan instead of being lost
            core.pend_job('apply', job_)
            flash(T('Saved. A scan is running right now: it is written for this book with the next scan.'), 'ok'); return redirect(url_for('review_page') + '#buecher')
        return redirect(url_for('run_view', run_id=new_id))
    elif item.get('kind') == 'brake':  # F922: the next run reads the decision (brake.begin)
        flash(T('Released: the next scans write these changes.') if action == 'accept' else T('The changes stay held back.'), 'ok')
    elif action == 'accept' and item.get('kind') in ('missing', 'empty_entry'):  # F900: nothing to apply
        flash(T('%(n)s entries cannot be applied automatically (fix them in ABS or discard them) - they stay on the list.', n=1), 'error'); return redirect(url_for('review_page') + '#buecher')
    elif action == 'accept':
        flash(T('Proposal confirmed: %(c)s. This kind is not written automatically yet - please change it in ABS.', c=item.get('candidate')), 'ok')
    else:
        flash(T('Proposal rejected: the book stays unchanged.'), 'ok')
    core.set_queue_decision(qid, action)
    return redirect(url_for('review_page') + '#buecher')


@app.route('/set-language/<path:key>/<lang_name>', methods=['POST'])
@login_required
def set_language(key, lang_name):
    """Review list 'wrong language': write the chosen library language right away (abs_apply: value check, journal, undo)."""
    s = core.load_settings()
    allowed = [x.strip() for x in str(s.get('BOOK_LANGUAGES') or 'English, German').split(',') if x.strip()]
    if lang_name not in allowed: abort(400)
    iid = key.split('_', 1)[-1]
    try: md = (core.abs_get(s, f'/api/items/{iid}').json().get('media') or {}).get('metadata') or {}
    except Exception: flash(T('ABS not reachable.'), 'error'); return redirect(url_for('review_page') + '#sonstiges')
    rid = 'review-' + datetime.now().strftime('%Y%m%d-%H%M%S-%f')  # F137
    os.makedirs(core.REPORT_DIR, exist_ok=True)
    with open(os.path.join(core.REPORT_DIR, f'planned_changes_{rid}.jsonl'), 'w', encoding='utf-8') as f:
        f.write(json.dumps({'run': rid, 'ts': datetime.now().isoformat(timespec='seconds'), 'item': iid, 'key': key, 'title': md.get('title'),
                            'field': 'language', 'old': md.get('language'), 'new': lang_name, 'source': 'review_list', 'dry_run': True}, ensure_ascii=False) + '\n')
    new_id, err = core.RUNNER.start('apply', undo_args=['--run', rid, '--apply'], label=f"Language from the review list: {md.get('title')}", run_settings={'ABS_BACKUP': False})
    if err: flash(T(err), 'error'); return redirect(url_for('review_page') + '#sonstiges')
    core.drop_review_entry('languages', key)  # F193 (parallel review 2026-12-02): the entry stayed (a second click started another apply)
    return redirect(url_for('run_view', run_id=new_id))


@app.route('/review/<path:mid>/<action>', methods=['POST'])
@login_required
def review_action(mid, action):
    if action == 'remove_series':  # review list Other: take this series off the book (abs_apply: value check, journal, undo)
        x = next((r for r in core.review().get('other', []) if r.get('id') == mid), None)
        if not x: abort(404)
        try: cur = ((core.abs_get(core.load_settings(), f"/api/items/{x['item']}").json().get('media') or {}).get('metadata') or {}).get('series') or []
        except Exception: flash(T('ABS not reachable.'), 'error'); return redirect(url_for('review_page') + '#sonstiges')
        new = [{'name': s.get('name'), 'sequence': s.get('sequence')} for s in cur if s.get('name') != x['series']]
        old = [{'name': s.get('name'), 'sequence': s.get('sequence')} for s in cur]
        rid = 'review-' + datetime.now().strftime('%Y%m%d-%H%M%S-%f')  # F137
        os.makedirs(core.REPORT_DIR, exist_ok=True)
        with open(os.path.join(core.REPORT_DIR, f'planned_changes_{rid}.jsonl'), 'w', encoding='utf-8') as f:
            f.write(json.dumps({'run': rid, 'ts': datetime.now().isoformat(timespec='seconds'), 'item': x['item'], 'key': x['key'], 'title': x['title'],
                                'field': 'series', 'old': old, 'new': new, 'source': 'review_list', 'dry_run': True, 'mid': mid}, ensure_ascii=False) + '\n')  # F355: mid
        core.set_decision(mid, 'removed')
        job_ = {'undo_args': ['--run', rid, '--apply'], 'label': f"Series removed from the review list: {x['title']}", 'run_settings': {'ABS_BACKUP': False}}
        new_id, err = core.RUNNER.start('apply', **job_)
        if err:  # F117: the decision 'removed' is saved - the change waits for the running scan
            core.pend_job('apply', job_)
            flash(T('Saved. A scan is running right now: it is written for this book with the next scan.'), 'ok'); return redirect(url_for('review_page') + '#sonstiges')
        return redirect(url_for('run_view', run_id=new_id))
    if action == 'remove_outlier':  # F128 review list Other: take the genre / tag off this book (abs_apply: value check, journal, undo); never added again
        x = next((r for r in core.review().get('outliers', []) if r.get('id') == mid), None)
        if not x: abort(404)
        try: it_ = core.abs_get(core.load_settings(), f"/api/items/{x['item']}").json()
        except Exception: flash(T('ABS not reachable.'), 'error'); return redirect(url_for('review_page') + '#sonstiges')
        media_ = it_.get('media') or {}
        cur = list((media_.get('metadata') or {}).get('genres') or []) if x['field'] == 'genres' else list(media_.get('tags') or [])
        new = [v for v in cur if str(v).strip().lower() != str(x['value']).strip().lower()]
        core.add_user_drop(x['key'], x['field'], x['value'])
        core.set_decision(mid, 'removed')
        if new == cur:
            flash(T('Decision saved. It is applied with the next scan.'), 'ok'); return redirect(url_for('review_page') + '#sonstiges')
        rid = 'review-' + datetime.now().strftime('%Y%m%d-%H%M%S-%f')  # F137
        os.makedirs(core.REPORT_DIR, exist_ok=True)
        with open(os.path.join(core.REPORT_DIR, f'planned_changes_{rid}.jsonl'), 'w', encoding='utf-8') as f:
            f.write(json.dumps({'run': rid, 'ts': datetime.now().isoformat(timespec='seconds'), 'item': x['item'], 'key': x['key'], 'title': x['title'],
                                'field': x['field'], 'old': cur, 'new': new, 'source': 'review_list', 'dry_run': True, 'mid': mid}, ensure_ascii=False) + '\n')  # F397: reopened when the apply fails
        job_ = {'undo_args': ['--run', rid, '--apply'], 'label': f"Genre or tag removed from the review list: {x['value']} ({x['title']})", 'run_settings': {'ABS_BACKUP': False}}
        new_id, err = core.RUNNER.start('apply', **job_)
        if err:
            core.pend_job('apply', job_)
            flash(T('Saved. A scan is running right now: it is written for this book with the next scan.'), 'ok'); return redirect(url_for('review_page') + '#sonstiges')
        return redirect(url_for('run_view', run_id=new_id))
    if action not in ('merge', 'keep', 'merge_as'): abort(400)
    if action == 'merge_as':  # merge, but the candidate's name becomes the target ('choose the target name')
        x = next((r for k in ('series', 'authors') for r in core.review().get(k, []) if r.get('id') == mid), None)
        if not x: abort(404)
        core.set_decision(mid, 'merge', target=x.get('series'))
    else: core.set_decision(mid, action)
    flash(T('Decision saved. It is applied with the next scan.'), 'ok')
    return redirect(url_for('review_page') + ('#autoren' if mid.startswith('author|') else '#sonstiges' if mid.startswith(('other|', 'outlier|')) else '#reihen'))


# ---------------------------------------------------------------- runs
@app.route('/runs', methods=['GET', 'POST'])
@login_required
def runs():
    if request.method == 'POST':
        a = request.form.get('action')
        if a == 'stop':
            core.RUNNER.stop(); flash(T('The scan is being stopped.'), 'ok'); return redirect(url_for('runs'))
        rs, items = None, None
        if a == 'start':  # scan page: tasks as checkboxes (metadata & ratings / authors / series) + test-run switch
            core.save_scan_form(request.form)  # remembered for the next visit (never changes the settings)
            meta, authors, series, chap = (request.form.get(k) == 'on' for k in ('task_meta', 'task_authors', 'task_series', 'task_chapters'))
            # user 2026-11-26: ONE 'Authors' box for the three author steps (spellings, only real authors, empty authors); each step as set in
            # the settings - all three when none is switched on there (the box must do something)
            s_a = core.load_settings()
            a3 = [bool(s_a.get(k)) for k in ('AUTHOR_NORMALIZE', 'REMOVE_ROLE_CREDITS', 'REMOVE_EMPTY_AUTHORS')]
            authors, roles, empty = (x and authors for x in (a3 if any(a3) else [True] * 3))
            rm = [src for src in ('audible', 'goodreads', 'hardcover') if request.form.get(f'rm_{src}') == 'on']
            if rm:  # remove-ratings task: runs alone (no searches, no metadata)
                dry = request.form.get('dry') == 'on'
                s_ = core.load_settings()
                items, note = (None, T('all books'))
                if request.form.get('custom') == '1' and request.form.get('selection', 'all') != 'all':
                    items, note = core.select_items(s_, request.form.get('selection'), request.form.get('list', ''), limit=5000)
                    if not items: flash(T('No books for this selection (%(n)s).', n=note), 'error'); return redirect(url_for('runs'))
                run_id, err = core.RUNNER.start('full', dry_run=dry, only_items=items, label=f"{'Test run' if dry else 'Scan (real)'}: remove ratings ({', '.join(rm)}) – {note}",
                                                run_settings={'REMOVE_RATINGS': ','.join(rm), 'ABS_BACKUP': request.form.get('backup') == 'on'})
                if err: flash(T(err), 'error'); return redirect(url_for('runs'))
                return redirect(url_for('run_view', run_id=run_id))
            if not (meta or authors or series or roles or empty or chap): flash(T('Please choose at least one task.'), 'error'); return redirect(url_for('runs'))
            dry = request.form.get('dry') == 'on'
            if chap and not (meta or authors or series or roles or empty):  # chapters alone: the chapter check of the whole library / selection
                s_ = core.load_settings(); items, note = None, T('all books')
                if request.form.get('custom') == '1' and request.form.get('selection', 'all') != 'all':
                    items, note = core.select_items(s_, request.form.get('selection'), request.form.get('list', ''), limit=5000)
                    if not items: flash(T('No books for this selection (%(n)s).', n=note), 'error'); return redirect(url_for('runs'))
                run_id, err = core.RUNNER.start('chapters', dry_run=dry, only_items=items, label=f"{'Test run' if dry else 'Scan (real)'}: chapters – {note}",
                                                run_settings={'ABS_BACKUP': False})
                if err: flash(T(err), 'error'); return redirect(url_for('runs'))
                return redirect(url_for('run_view', run_id=run_id))
            kind = 'full' if meta else 'series'  # without metadata only the series/author task runs (whole library)
            tasks = [t for t, on in (('metadata', meta), ('authors', authors), ('series', series), ('only real authors', roles), ('empty authors', empty)) if on]
            label = f"{'Test run' if dry else 'Scan (real)'}: {', '.join(tasks)}"
            rs = {**({'BRAKE': request.form.get('brake') == 'on'} if request.form.get('brake_shown') else {}), 'SERIES_MERGE': series, 'AUTHOR_NORMALIZE': authors, 'REMOVE_ROLE_CREDITS': roles, 'REMOVE_EMPTY_AUTHORS': empty,
                  'ABS_BACKUP': request.form.get('backup') == 'on'}
        else:  # older buttons (kept for links / scripts)
            kind = {'run': 'full', 'dry': 'full', 'series': 'series'}.get(a)
            if not kind: abort(400)
            dry = True if a == 'dry' else (False if a == 'run' else None)
            label = {'run': 'Scan (real)', 'dry': 'Test run', 'series': 'Series & report only'}[a]
        if request.form.get('custom') == '1' and kind == 'full':  # options for THIS run only
            s = core.load_settings()
            def num(k):
                try: return max(core.NUM_MIN.get(k, 0), int(request.form.get(k, s.get(k))))  # F349
                except (TypeError, ValueError): return s.get(k)
            rs = dict(rs or {}, BATCH_SIZE=num('BATCH_SIZE'), REFRESH_DAYS=num('REFRESH_DAYS'))
            rs['HARDCOVER_ENABLED'] = request.form.get('HARDCOVER_ENABLED') == 'on'  # Goodreads: background mode only
            if a != 'start': rs['SERIES_MERGE'] = request.form.get('SERIES_MERGE') == 'on'
            mode = request.form.get('selection', 'all')
            items, note = core.select_items(s, mode, request.form.get('list', ''), limit=min(rs['BATCH_SIZE'] or 300, 1500))
            if mode != 'all' and not items: flash(T('No books for this selection (%(n)s).', n=note), 'error'); return redirect(url_for('runs'))
            if items is None: note = f"up to {rs['BATCH_SIZE']} of all due books"  # 'all' picks from all due books, the batch size still limits it
            label += f" – {note}"
        chap_items = items
        if a == 'start' and request.form.get('task_chapters') == 'on' and kind != 'full' and request.form.get('custom') == '1' \
                and request.form.get('selection', 'all') != 'all':
            # F509 (review 2026-12-06): without metadata the series/author task runs on the whole library (items None) - the chapter
            # follow-up still gets the user's own selection (like the chapters-only branch), not a whole-library chapter check
            chap_items, cnote = core.select_items(core.load_settings(), request.form.get('selection'), request.form.get('list', ''), limit=5000)
            if not chap_items: flash(T('No books for this selection (%(n)s).', n=cnote), 'error'); return redirect(url_for('runs'))
        after_ = [('chapters', {'dry_run': dry, 'only_items': chap_items, 'label': f"{'Test run' if dry else 'Scan (real)'}: chapters", 'run_settings': {'ABS_BACKUP': False}})] \
            if a == 'start' and request.form.get('task_chapters') == 'on' else None  # chapters after the other tasks (one script at a time)
        run_id, err = core.RUNNER.start(kind, dry_run=dry, label=label, only_items=items, run_settings=rs, after=after_)
        if err: flash(T(err), 'error'); return redirect(url_for('runs'))
        return redirect(url_for('run_view', run_id=run_id))
    s = core.load_settings()
    return render_template('runs.html', runs=core.RUNNER.runs()[:100], s=s, f=core.scan_form(s))


@app.route('/api/scan_form', methods=['POST'])
@login_required
def api_scan_form():
    """Scan page: every change is saved at once, so leaving the page (e.g. to the settings) keeps the choices."""
    core.save_scan_form(request.form)
    return jsonify(ok=True)


@app.route('/run/<run_id>')
@login_required
def run_view(run_id):
    run = core.RUNNER.get(run_id) or abort(404)
    changes = core.run_changes(run_id) if run['status'] != 'running' else []
    return render_template('run.html', run=run, changes=changes, back=request.args.get('back'))


@app.route('/api/run/<run_id>/progress')
@login_required
def api_run_progress(run_id):
    run = core.RUNNER.get(run_id) or abort(404)
    p = core.safe_path('log', run['log']) if run.get('log') else None
    return jsonify(status=run['status'], **(core.run_progress(p, dict(run, _log_path=p)) if p else {}))


@app.route('/api/run/<run_id>/log')
@login_required
def api_run_log(run_id):
    run = core.RUNNER.get(run_id) or abort(404)
    name = run['log'] if os.path.exists(os.path.join(core.LOG_DIR, run['log'])) else run['console']
    text, off = core.read_tail(os.path.join(core.LOG_DIR, name), _offset())
    return jsonify(text=text, offset=off, status=run['status'])


@app.route('/ratings/rewrite-symbols', methods=['POST'])
@login_required
def rewrite_symbols():
    """Settings: rewrite the symbols of EVERY rating block to the saved 'Rating symbols' (values kept, journaled, undoable)."""
    run_id, err = core.RUNNER.start('full', dry_run=request.form.get('dry') == 'on', label=f"Change all rating symbols ({core.load_settings().get('RATING_ICONS')})",
                                    run_settings={'REWRITE_RATING_SYMBOLS': True, 'ABS_BACKUP': request.form.get('backup') == 'on'})
    if err: flash(T(err), 'error'); return redirect(url_for('settings') + '#metadata')
    return redirect(url_for('run_view', run_id=run_id))


@app.route('/ratings/move', methods=['POST'])
@login_required
def move_ratings():
    """F1622: settings, 'Change now' beside 'Rating block position': the position chosen in the form (saved first, a test run saves nothing) for the rating block of EVERY book, once."""
    s, pos, dry = core.load_settings(), request.form.get('position'), request.form.get('dry') == 'on'
    if pos not in ('top', 'bottom'): pos = s.get('RATING_POSITION') or 'top'
    if not dry and pos != s.get('RATING_POSITION') and not core.RUNNER.running(): s['RATING_POSITION'] = pos; core.save_settings(s, force=True)
    run_id, err = core.RUNNER.start('full', dry_run=dry, label=f"Ratings {'below' if pos == 'bottom' else 'above'} the description (all books)",
                                    run_settings={'MOVE_RATINGS': True, 'RATING_POSITION': pos, 'ABS_BACKUP': request.form.get('backup') == 'on'})
    if err: flash(T(err), 'error'); return redirect(url_for('settings') + '#metadata')
    return redirect(url_for('run_view', run_id=run_id))


@app.route('/years/change', methods=['POST'])
@login_required
def change_years():
    """F1995: settings, 'Change now' beside 'Year of audiobooks': the choice of the form (saved first, a test run saves nothing) for EVERY audiobook, once. Only the years, from the kept values."""
    s, year, dry = core.load_settings(), request.form.get('year'), request.form.get('dry') == 'on'
    if year not in ('book', 'audio'): year = s.get('AUDIOBOOK_YEAR') or 'book'
    if not dry and year != s.get('AUDIOBOOK_YEAR') and not core.RUNNER.running(): s['AUDIOBOOK_YEAR'] = year; core.save_settings(s, force=True)
    run_id, err = core.RUNNER.start('full', dry_run=dry, label=f"Year of the audiobooks: {'release of the audiobook' if year == 'audio' else 'first publication'}",
                                    run_settings={'YEARS_NOW': True, 'AUDIOBOOK_YEAR': year, 'ABS_BACKUP': request.form.get('backup') == 'on'})
    if err: flash(T(err), 'error'); return redirect(url_for('settings') + '#metadata')
    return redirect(url_for('run_view', run_id=run_id))


@app.route('/authors/fill', methods=['POST'])
@login_required
def fill_authors():
    """F1672: settings, 'Fill now' below 'Photos and biographies of the authors': every author who lacks one is looked up at once, not only those whose day has come."""
    if not core.load_settings().get('AUTHOR_META'): flash(T('Photos and biographies of the authors are switched off. Switch them on and save first.'), 'error'); return redirect(url_for('settings') + '#metadata')
    run_id, err = core.RUNNER.start('full', dry_run=request.form.get('dry') == 'on', label='Photos and biographies of the authors', run_settings={'AUTHORS_NOW': True, 'ABS_BACKUP': request.form.get('backup') == 'on'})
    if err: flash(T(err), 'error'); return redirect(url_for('settings') + '#metadata')
    return redirect(url_for('run_view', run_id=run_id))


@app.route('/api/search')
@login_required
def api_search():
    """Instant search (top bar): books (title / author / ASIN), series and authors - from the result list and the series cache."""
    q = (request.args.get('q') or '').strip().lower()
    if len(q) < 2: return jsonify(books=[], series=[], authors=[])
    books, authors = [], {}
    for k, r in core.search_rows():  # I18: small cached list (results.json 10 MB was read on every keystroke)
        t, a = r.get('title') or '', r.get('author') or ''
        if q in t.lower() or q in a.lower() or q == str(r.get('asin') or '').lower():
            books.append({'key': k, 'title': t, 'author': a, 'id': r.get('id') or k.split('_', 1)[-1], 'exact': t.lower() == q, 'starts': t.lower().startswith(q)})
        if q in a.lower(): authors[a] = authors.get(a, 0) + 1
    books.sort(key=lambda b: (not b['exact'], not b['starts'], b['title'].lower()))
    try: ser = [{'name': s['name'], 'n': len(s['books']), 'missing': s['missing_rel']} for s in core.library_series() if q in s['name'].lower()][:6]
    except Exception: ser = []
    return jsonify(books=books[:8], series=ser, authors=[{'name': n, 'n': c} for n, c in sorted(authors.items(), key=lambda x: -x[1])[:5]])


@app.route('/sw.js')
def sw():
    """Service worker at the site root (scope '/') so the web UI can be installed as an app."""
    resp = send_file(os.path.join(app.static_folder, 'sw.js'), mimetype='application/javascript'); resp.headers['Cache-Control'] = 'no-cache'
    return resp


@app.route('/api/whatsnew')
@login_required
def api_whatsnew():
    """Overview banner: what happened since the last visit (browser time, ISO)."""
    raw_ = (request.args.get('since') or '').strip()
    since = raw_[:19]
    if not since: return jsonify(changes=0, books=0, review=0, volumes=0)
    from datetime import timezone as _tz
    # F192 (parallel review 2026-12-02): the browser sends UTC ('...Z'); cutting the 'Z' read it as local time - every banner was 1-2 h off
    try:
        dt_ = datetime.fromisoformat(raw_.replace('Z', '+00:00')) if 'T' in raw_ else None
        since_utc = dt_.astimezone(_tz.utc).isoformat()[:19] if dt_ else since
        since_local = dt_.astimezone().strftime('%Y-%m-%d %H:%M') if dt_ else since[:16].replace('T', ' ')
    except ValueError: since_utc, since_local = since, since[:16].replace('T', ' ')
    ch, books = 0, set()
    try:
        with open(os.path.join(core.CONFIG_DIR, 'changes.jsonl'), encoding='utf-8', errors='replace') as f:  # F543 (round 78)
            for l in f:
                if '"dry_run": true' in l: continue
                # improvement 2026-12-01 (I9): the time stamp read from the text first - only newer lines are parsed (0.7 s per dashboard view)
                i_ = l.find('"ts": "')
                if i_ >= 0 and l[i_ + 7:i_ + 26] <= since_utc: continue
                try: e = json.loads(l)
                except ValueError: continue
                if not isinstance(e, dict): continue  # F543 (round 78): like F540 - a torn line ('5', 'null') gave HTTP 500
                if str(e.get('ts') or '')[:19] > since_utc and e.get('field') != 'description': ch += 1; books.add(e.get('key'))
    except OSError: pass
    rv = sum(1 for x in core.open_queue() if str(x.get('ts') or '')[:19] > since_utc)
    rep = core._load_json(os.path.join(core.REPORT_DIR, 'missing_in_series.json'), {})
    vol = sum(1 for s in rep.get('series') or [] for m in s.get('missing') or [] if m.get('new')) if (rep.get('generated') or '') > since_local else 0
    return jsonify(changes=ch, books=len(books), review=rv, volumes=vol)


@app.route('/api/status')
@login_required
def api_status():
    nxt = core.next_run_time(core.load_settings())
    return jsonify(running=core.RUNNER.running(), current=core.RUNNER.current, next_run=nxt.isoformat() if nxt else None)


# ---------------------------------------------------------------- logs
@app.route('/logs')
@login_required
def logs():
    return render_template('logs.html', files=core.log_files())


@app.route('/logs/view/<kind>/<path:name>')
@login_required
def log_view(kind, name):
    p = core.safe_path(kind, name) or abort(404)
    return render_template('log_view.html', kind=kind, name=name, size=os.path.getsize(p))


@app.route('/api/log/<kind>/<path:name>')
@login_required
def api_log(kind, name):
    p = core.safe_path(kind, name) or abort(404)
    text, off = core.read_tail(p, _offset())
    return jsonify(text=text, offset=off)


@app.route('/logs/download/<kind>/<path:name>')
@login_required
def log_download(kind, name):
    p = core.safe_path(kind, name) or abort(404)
    return send_file(p, as_attachment=True, download_name=name)


@app.route('/logs/zip')
@login_required
def logs_zip():
    return send_file(core.zip_logs(), as_attachment=True, download_name=f"abs_ratings_logs_{datetime.now():%Y%m%d-%H%M}.zip",
                     mimetype='application/zip')


@app.route('/series')
@login_required
def series_page():
    """Series and missing volumes on one page (user 2026-11-15): tiles (books with covers, gaps in place) or a compact list of the
    missing volumes; filters all / incomplete / new / complete / problems; hide a series or volume."""
    data = core.library_series(request.args.get('refresh') == '1')
    return render_template('series.html', series=data, generated=core._SERIES_CACHE.get('generated'),
                           view=request.args.get('view') or '', f=request.args.get('f') or '')


@app.route('/series/rename', methods=['POST'])
@login_required
def series_rename():
    """Rename a series on all its books (= merge into an existing name). abs_apply: value check, journal, undo, no backup."""
    lib, old, new = request.form.get('lib', ''), request.form.get('old', ''), (request.form.get('new') or '').strip()
    if not new or new == old: return redirect(url_for('series_page'))
    s = core.load_settings()
    se = next((x for x in core.library_series() if x['lib'] == lib and x['name'] == old), None)
    if not se: abort(404)
    rid = 'series-' + datetime.now().strftime('%Y%m%d-%H%M%S-%f')  # F137
    os.makedirs(core.REPORT_DIR, exist_ok=True)
    unread_ = 0
    with open(os.path.join(core.REPORT_DIR, f'planned_changes_{rid}.jsonl'), 'w', encoding='utf-8') as f:
        for b in se['books']:
            try: md = (core.abs_get(s, f"/api/items/{b['id']}").json().get('media') or {}).get('metadata') or {}
            except Exception: unread_ += 1; continue
            cur = [{'name': x.get('name'), 'sequence': x.get('sequence')} for x in md.get('series') or []]
            newl, seen = [], {}
            for x in cur:
                nm = new if x['name'] == old else x['name']
                if nm.lower() in seen:
                    # F355 (parallel review round 12): the book already IS in the target series - its own number wins (the renamed entry came
                    # first in ABS order and kept ITS number: 'X' #2 + 'Other' #1 -> 'Other' #2)
                    if x['name'] != old and x.get('sequence'): newl[seen[nm.lower()]]['sequence'] = x['sequence']
                    continue
                seen[nm.lower()] = len(newl); newl.append({'name': nm, 'sequence': x['sequence']})
            f.write(json.dumps({'run': rid, 'ts': datetime.now().isoformat(timespec='seconds'), 'item': b['id'], 'key': b['key'], 'title': b['title'],
                                'field': 'series', 'old': cur, 'new': newl, 'source': 'series_page', 'dry_run': True}, ensure_ascii=False) + '\n')
    core._SERIES_CACHE['data'] = None
    if unread_:  # F330 (parallel review round 7): books ABS could not read were silently left out - the series ended up split
        flash(T('ABS not reachable: %(n)s entries stay on the list - process them again later.', n=unread_), 'error')
        return redirect(url_for('series_page'))
    new_id, err = core.RUNNER.start('apply', undo_args=['--run', rid, '--apply'], label=f"Series renamed: {old} → {new}", run_settings={'ABS_BACKUP': False})
    if err: flash(T(err), 'error'); return redirect(url_for('series_page'))
    return redirect(url_for('run_view', run_id=new_id))


@app.route('/missing')
@login_required
def missing_page():
    """Old address of the missing-volumes page: now the series page (list view, incomplete series)."""
    return redirect(url_for('series_page', view='list', f='inc'))


@app.route('/missing/hide', methods=['POST'])
@login_required
def missing_hide():
    kind, ident, hide = request.form.get('kind'), request.form.get('id') or '', request.form.get('hide') != '0'
    if kind not in ('series', 'volumes') or not ident: abort(400)
    core.set_missing_hidden(kind, ident, hide)
    core._SERIES_CACHE['data'] = None  # counts change
    return redirect(url_for('series_page', view=request.form.get('view') or None, f=request.form.get('f') or None)
                    + (f"#s-{request.form.get('anchor')}" if request.form.get('anchor') else ''))


@app.route('/books')
@login_required
def books():
    """All processed books with their certainty score (sortable, filterable)."""
    sort, direction, q = request.args.get('sort', 'certainty'), request.args.get('dir', 'asc'), (request.args.get('q') or '').lower()
    mx = request.args.get('max', type=int)
    rows = [dict(r, key=k) for k, r in core.results().items()
            if (not q or q in (r.get('title') or '').lower() or q in (r.get('author') or '').lower()) and (mx is None or (r.get('certainty') is not None and r['certainty'] <= mx))]
    keyf = {'certainty': lambda r: (r.get('certainty') is None, r.get('certainty') or 0), 'title': lambda r: (r.get('title') or '').lower(),
            'status': lambda r: r.get('status') or '', 'author': lambda r: (r.get('author') or '').lower()}.get(sort, lambda r: 0)
    rows.sort(key=keyf, reverse=(direction == 'desc'))
    return render_template('books.html', rows=rows[:1000], total=len(rows), sort=sort, direction=direction, q=q, mx=mx, others=core.other_books(q) if q else [])


@app.route('/status')
@login_required
def status():
    return redirect(url_for('dashboard') + '#coverage')


def status_context():
    rows, generated = core.coverage()
    trend = core.coverage_trend()
    first = {k: v for k, v in (trend[0]['pct'] if len(trend) > 1 else {}).items()}
    return dict(rows=rows, authors=core.author_status(), generated=generated, newbooks=core.new_books(), api=core.api_status(), isbn_bad=core.isbn_report(), locks=core.lock_report(), first=first,
                first_ts=(trend[0]['ts'] if len(trend) > 1 else ''), points=len(trend), health=core.health())


@app.route('/report')
@login_required
def report():
    p = core.safe_path('report', 'library_report.html') or abort(404)
    return send_file(p)


# ---------------------------------------------------------------- settings
@app.route('/settings', methods=['GET', 'POST'])
@login_required
def settings():
    s = core.load_settings()
    if request.method == 'POST':
        # one section per form: only the fields of THIS section are read (an unticked box elsewhere must not become "off")
        sec = request.form.get('section', '')
        groups_in = set(core.SECTIONS.get(sec) or core.SECTION_ALIASES.get(sec) or ())
        for key, label, ftype, default, help_, group in core.FIELDS:
            if group not in groups_in: continue
            if ftype == 'secret':
                v = request.form.get(key, '')
                if v.strip(): s[key] = v.strip()
                elif request.form.get(f'clear_{key}'): s[key] = ''
            elif ftype == 'libraries':
                s[key] = ','.join(request.form.getlist(key)) or request.form.get(f'{key}_manual', '').strip()
            elif ftype == 'bool':
                s[key] = request.form.get(key) == 'on'
            else:
                raw_v = request.form.get(key, default)
                if ftype in ('int', 'float') and not str(raw_v if raw_v is not None else '').strip():
                    continue  # F220 (parallel review round 2): an emptied number field saved 0 (ABS_TIMEOUT=0 broke every ABS request) - kept
                try:
                    v_ = core.coerce(ftype, raw_v)
                    if ftype in ('int', 'float') and not core.num_ok(key, v_): raise ValueError(key)  # F326
                    s[key] = v_
                except ValueError: flash(T('%(l)s: invalid value', l=T(label)), 'error')
        if 'Schedule' in groups_in:
            s['schedule_enabled'] = request.form.get('schedule_enabled') == 'on'
            s['schedule_mode'] = 'cron' if request.form.get('schedule_mode') == 'on' else 'simple'
            s['schedule_days'] = [int(d) for d in request.form.getlist('schedule_days') if str(d).isdigit() and int(d) <= 6]  # F109
            t_ = request.form.get('schedule_time') or '02:30'  # F265 (parallel review round 4): '24:00' made every page a 500
            if re.fullmatch(r'([01]?\d|2[0-3]):[0-5]\d', t_): s['schedule_time'] = t_
            else: flash(T('%(l)s: invalid value', l=T('Time')), 'error')
            s['schedule_cron'] = (request.form.get('schedule_cron') or '').strip() or '30 2 * * *'
            if s['schedule_mode'] == 'cron' and s['schedule_enabled'] and not core.next_run_time(s):
                # 2026-11-15: '0 */6* * *' (a missing space) was saved and silently stopped every scheduled scan for a day
                flash(T('Schedule: invalid cron expression "%(c)s" - not saved. It needs 5 fields separated by spaces: minute hour day month weekday, e.g. 0 */6 * * *', c=s['schedule_cron']), 'error')
                # F327 (parallel review round 7): the redirect threw away the WHOLE section (DRY_RUN, BATCH_SIZE ...) - only the schedule stays old
                old_ = core.load_settings()
                for k_ in ('schedule_cron', 'schedule_mode', 'schedule_enabled'): s[k_] = old_.get(k_, False if k_ == 'schedule_enabled' else s.get(k_))
        if 'Notifications' in groups_in:
            s['apprise_url'] = (request.form.get('apprise_url') or '').strip()
            s['notify_events'] = [e for e in core.NOTIFY_EVENTS if request.form.get('ev_' + e) == 'on']
        if not groups_in: flash(T('Unknown section.'), 'error'); return redirect(url_for('settings'))
        moved_, years_ = (s.get(k_) != core.load_settings().get(k_) for k_ in ('RATING_POSITION', 'AUDIOBOOK_YEAR'))
        core.save_settings(s, force=True)
        flash(T('%(s)s: saved.', s=T(sec)), 'ok')
        if moved_: flash(T('The ratings of the existing books stay where they are until you press "Change now" beside the position.'), 'ok')  # F1622
        if years_: flash(T('The existing audiobooks keep their year until you press "Change now" beside the choice.'), 'ok')  # F1995
        return redirect(url_for('settings') + '#' + core.section_slug(sec))
    libs = core.abs_libraries(s) if s.get('ABS_URL') and s.get('API_TOKEN') else []
    groups = {}
    for f in core.FIELDS: groups.setdefault(f[5], []).append(f)
    return render_template('settings.html', notify_events=core.notify_events(s), gcal_state=core.calendar_state(), grmode=core.GR_BG.status(), s=s, groups=groups, sections=core.SECTIONS, slug=core.section_slug, adv=core.ADVANCED, subheads=core.SUBHEADS, depends=core.DEPENDS, providers=core.PROVIDERS,
                           libs=libs, selected={x.strip() for x in (s.get('LIBRARY_IDS') or '').replace(';', ',').split(',') if x.strip()}, next_run=core.next_run_time(s))


@app.route('/export.csv')
@login_required
def export_csv():
    """All checked books with status, ASIN, sources and certainty (from the last check) as CSV."""
    import csv, io
    from flask import Response
    buf = io.StringIO(); w = csv.writer(buf)
    w.writerow(['title', 'author', 'status', 'asin', 'audible_store', 'goodreads', 'hardcover', 'certainty', 'checked', 'reason'])
    for k, r in sorted(core.results().items(), key=lambda x: (x[1].get('title') or '').lower()):
        w.writerow([r.get('title'), r.get('author'), r.get('status'), r.get('asin'), r.get('domain'), r.get('goodreads'), r.get('hardcover'),
                    r.get('certainty'), r.get('ts'), r.get('reason')])
    return Response(buf.getvalue(), mimetype='text/csv', headers={'Content-Disposition': 'attachment; filename=abs_ratings_books.csv'})


@app.route('/settings/export')
@login_required
def settings_export():
    from flask import Response
    return Response(json.dumps(core.settings_export(), indent=2, ensure_ascii=False), mimetype='application/json',
                    headers={'Content-Disposition': 'attachment; filename=abs_ratings_settings.json'})


@app.route('/settings/import', methods=['POST'])
@login_required
def settings_import():
    f = request.files.get('file')
    try: n = core.settings_import(json.load(f))
    except Exception: flash(T('This is no settings file.'), 'error'); return redirect(url_for('settings') + '#system')
    flash(T('%(n)s settings imported (tokens and password are never part of an export).', n=n), 'ok')
    return redirect(url_for('settings') + '#system')


@app.route('/api/test/<what>', methods=['POST'])
@login_required
def api_test(what):
    s = core.load_settings()
    if what == 'abs':
        if request.form.get('url'): s['ABS_URL'] = request.form['url']
        if request.form.get('token'): s['API_TOKEN'] = request.form['token']
        ok, msg = core.abs_test(s, T)
    elif what == 'hardcover':
        ok, msg = core.hardcover_test(request.form.get('token') or s.get('HARDCOVER_TOKEN', ''), T)
    elif what == 'notify':
        url = request.form.get('url') or s.get('apprise_url')
        ok = core.notify(dict(s, apprise_url=url), 'ABS Ratings: Test', T('Notifications work.'), force=True)
        msg = T('Test message sent.') if ok else T('Sending failed (check the URL).')
        if ok:  # ntfy: read the topic back - a redirect or a missing permission looks like success to Apprise
            for u in [x for x in re.split(r'[\s,]+', url or '') if x.startswith('ntfy') or re.match(r'https?://[^/]*ntfy[^/]*/[^/]+', x)]:
                u = re.sub(r'^http(s?)://', lambda m: 'ntfys://' if m.group(1) else 'ntfy://', u)
                chk = core.ntfy_check(u, 'ABS Ratings: Test')
                if chk == 'redirect': ok, msg = False, T('ntfy: the server redirects http to https - use ntfys:// (nothing arrived).')
                elif chk == 'not_stored': ok, msg = False, T('ntfy: the server did not store the message - no permission for this topic? (with a login: user:password@ or tk_token@ before the host)')
    elif what in ('gcal', 'gcal_sync'):  # check access + what a sync would do / sync now
        ok, n, err = core.calendar_sync(s, dry=(what == 'gcal'), key=request.form.get('key') or None, cal=request.form.get('cal') or None)
        if not ok: msg = T('Calendar: %(e)s', e=err)
        else:
            msg = T('%(w)s announced volumes with a date · %(c)s new · %(u)s changed · %(d)s removed · %(k)s unchanged',
                    w=n['wanted'], c=n['created'], u=n['updated'], d=n['deleted'], k=n['unchanged'])
            msg = (T('Access OK.') + ' ' + T('A sync would write:') + ' ' + msg) if what == 'gcal' else (T('Synced.') + ' ' + msg)
    elif what == 'cron':
        tmp = dict(s, schedule_enabled=True, schedule_mode='cron', schedule_cron=request.form.get('cron', ''))
        nxt = core.next_run_time(tmp)
        ok, msg = bool(nxt), (T('Next run: %(t)s', t=f"{nxt:%a %d.%m.%Y %H:%M}") if nxt else T('Invalid cron expression'))
    else: abort(404)
    return jsonify(ok=ok, msg=msg)


@app.route('/health')
def health():
    ok = core.abs_healthy(core.load_settings())
    return (jsonify(status='ok' if ok else 'abs unreachable'), 200 if ok else 503)


@app.template_filter('when')
def fmt_when(v):
    """Short and human for the header: 'today 02:30', 'tomorrow 02:30', 'Wed 02:30', else the date (user 2026-11-24)."""
    if not v: return '–'
    if isinstance(v, str):
        try: v = datetime.fromisoformat(v)
        except ValueError: return v
    if v.tzinfo: v = v.astimezone().replace(tzinfo=None)
    days = (v.date() - datetime.now().date()).days
    hm = v.strftime('%H:%M')
    if days == 0: return T('today %(t)s', t=hm)
    if days == 1: return T('tomorrow %(t)s', t=hm)
    if 1 < days < 7: return T(['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun'][v.weekday()]) + ' ' + hm
    return v.strftime('%d.%m. %H:%M')


@app.template_filter('dt')
def fmt_dt(v):
    if not v: return '–'
    if isinstance(v, str):
        try: v = datetime.fromisoformat(v)
        except ValueError: return v
    if v.tzinfo: v = v.astimezone()  # journal times are UTC ('...+00:00'): shown in local time (they were 1 h early, 2026-11-24)
    return v.strftime('%d.%m.%Y %H:%M')


@app.template_filter('size')
def fmt_size(n):
    for unit in ('B', 'KB', 'MB', 'GB'):
        if n < 1024: return f"{n:.0f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"


def on_sigterm(*_):
    """docker stop sends SIGTERM to the web UI only: the Goodreads background mode (own process group) is asked to end after its
    current book, within docker's 10 s grace period - before, docker killed it hard after those 10 s."""
    try: core.GR_BG.stop(timeout=8)
    finally: os._exit(0)


def main():
    os.makedirs(core.CONFIG_DIR, exist_ok=True)
    import signal
    signal.signal(signal.SIGTERM, on_sigterm)
    core.start_scheduler()
    from waitress import serve
    serve(app, host='0.0.0.0', port=int(os.getenv('PORT', 47823)), threads=8)


if __name__ == '__main__':
    main()
