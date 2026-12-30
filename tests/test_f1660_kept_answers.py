"""F1660 - F1663: after a program change the finished e-books also get what the ordinary step takes from Hardcover's KEPT answers (kept_answers.py): nobody is asked, no file is read, your values, locks and the brake count."""
import hashlib, json, logging, os, sys
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import abs_ratings as A, ebook_meta as E, kept_answers as K
KEY, TEXT = 'nf_b', "The life of Neil A. Armstrong, the first man on the moon, told from the papers of his family and from more than fifty hours of talks with him, who had never before spoken about his youth, his flights and the loss of his daughter."


class World:
    def __init__(w, mp, **md):
        w.mp, w.out, w.tags, w.got, w.refuse = mp, [], [], [], False; w.kept = {}; w.yc = {}
        m = {'title': 'First Man', 'subtitle': '', 'authorName': 'James R. Hansen', 'seriesName': '', 'language': 'English', 'genres': ['History'], 'publishedYear': '2005', 'publisher': 'Simon & Schuster', 'isbn': '9780743256315', 'description': TEXT, **md}
        w.it = {'id': 'b', 'libraryId': 'nf', 'path': '/b/non_fiction_books/James R. Hansen/First Man', 'addedAt': 1, 'media': {'tags': [], 'metadata': m}}
        mp.setattr(E, 'A', A, raising=False); mp.setattr(E, 'full', w.full); mp.setattr(A, 'abs_update', w.update); mp.setattr(A, 'journal_last', lambda *a: None); mp.setattr(E, 'answer_get855', lambda k: w.kept.get(k)); mp.setattr(E, 'lib_series_names732', lambda l: set())
        for n in ('HC_CACHE', 'HC_PREFETCH', 'MANUAL_FIELDS', '_UNDONE_VAL', '_SUB_DROPPED672', 'YEAR_IMPRINT1107', '_EY840', 'HC_WRONG849'): mp.setattr(A, n, {})
        mp.setattr(A.YS, 'CACHE', w.yc); mp.setattr(A.YS, 'ENABLED', True); mp.setattr(A.YS, '_get', lambda *a, **k: w.got.append('years')); mp.setattr(A, 'HARDCOVER_ENABLED', True); mp.setattr(A, 'HC_STATE', {'disabled': None, 'requests': 0}); mp.setattr(A, 'throttle', lambda *a: w.got.append('hardcover') or 1 / 0)
        mp.setattr(E, 'apple_description770', lambda *a, **k: w.got.append('apple') or ''); mp.setattr(E, 'review758', lambda *a, **k: w.got.append('review')); mp.setattr(A, 'library_nonfiction1103', lambda l: True); mp.setattr(A, 'year_writes666', lambda: {})
        for n in ('_AUDIO_BY750', '_CTX759', '_EB_ISBN755', '_EB_TEXT792', '_EDS766'): mp.setattr(E, n, {})
        mp.setattr(E, '_HCF760', {**E._HCF760, 'failed': False})  # 'no answer from Hardcover' stayed set behind these tests: test_f729 failed when it ran after them
        w.book()
    def full(w, i): w.got.append('item'); m = w.it['media']['metadata']; return json.loads(json.dumps({'id': 'b', 'path': w.it['path'], 'media': {'tags': w.it['media']['tags'], 'metadata': {**m, 'authors': [{'name': m['authorName']}], 'series': []}}}))
    def update(w, iid, key, title, up, old, src, tags=None, old_tags=None, written=None, **k):
        if w.refuse: return False
        if tags is not None: w.tags.append(tags)
        if up: w.out.append((dict(up), src))
        if written is not None: written.update(up)
        return True
    def book(w, t='First Man: The Life of Neil A. Armstrong', au=('James R. Hansen',), roles=(('James R. Hansen', 'author'),), **c):
        A.HC_CACHE[KEY] = {'id': 7, 'slug': 'first-man', 't': t, 'y': 2005, 'ey': [2005, 2005, 2005, 2018], **c}; w.kept['aut871:' + hashlib.sha1(E.HC_BOOK871.encode()).hexdigest()[:8] + ':7'] = {'b': [t, list(au)], **({'r': [list(x) for x in roles]} if roles else {})}
    def eds(w, *eds, desc=''): w.kept[E.eds_key855(7)] = {'editions': list(eds), 'books_by_pk': {'description': desc}}
    def go(w, **k): st = {}; w.out.clear(); w.got.clear(); K.book(E, 'nf', w.it, False, st); return [u for u, _ in w.out]


@pytest.fixture
def w(monkeypatch): return World(monkeypatch)


def ed(isbn, pub='Simon & Schuster', **k): return {'isbn_13': isbn, 'publisher': {'name': pub}, 'language': {'language': 'English'}, 'reading_format_id': 1, 'users_count': 5, **k}


def test_the_subtitle_of_the_kept_title_once(w, caplog):
    caplog.set_level(logging.INFO); assert w.go() == [{'subtitle': 'The Life of Neil A. Armstrong'}] and w.out[0][1] == E.HC_SOURCE2 and w.got == ['item'] and 'from the kept answers' in caplog.text
    assert w.go() == [] and w.got == []  # the listing knows it: not even the item is asked for


@pytest.mark.parametrize('how', ['lock', 'lock_all', 'manual', 'undone', 'taken off before', 'other book', 'other author', 'no people kept', 'rating only', 'has one', 'off'])
def test_no_subtitle(w, how):
    m = w.it['media']
    if how.startswith('lock'): m['tags'] = ['lock_all' if how == 'lock_all' else 'lock_subtitle']
    if how == 'manual': A.MANUAL_FIELDS[KEY] = {'subtitle': {}}
    if how == 'undone': A._UNDONE_VAL[KEY, 'subtitle'] = {A.listing_value('subtitle', 'The Life of Neil A. Armstrong')}
    if how == 'taken off before': w.mp.setattr(A, 'sub_dropped672', lambda *a: True)
    if how == 'other book': w.book('First Light: The Life of Neil A. Armstrong')
    if how == 'other author': w.book(au=('Jane Doe',))
    if how == 'no people kept': w.kept.clear()
    if how == 'rating only': A.HC_CACHE[KEY]['ro'] = 1
    if how == 'has one': m['metadata']['subtitle'] = 'A Biography'
    if how == 'off': w.mp.setattr(A, 'HARDCOVER_ENABLED', False)
    assert w.go() == [] and 'hardcover' not in w.got


def test_the_brake_holds_it_and_nothing_is_counted(w):
    w.refuse = True; st = {}; K.book(E, 'nf', w.it, False, st); assert not st and w.it['media']['metadata']['subtitle'] == ''


def test_labels_from_the_kept_votes(w):
    """'The Relentless Moon' without 'Space Exploration' until its turn. Undone by you or held back: no line, no count, the listing keeps what ABS has."""
    w.book('First Man', gv=[['x', 9]]); w.mp.setattr(E, 'ebook_tags752', lambda cur, *a: ['Space Exploration']); w.refuse = True; st = {}; K.book(E, 'nf', w.it, False, st); assert not st and w.it['media']['tags'] == []
    w.refuse = False; K.book(E, 'nf', w.it, False, st); assert st == {'tags': 1} and w.tags == [['Space Exploration']]; K.book(E, 'nf', w.it, False, st); assert len(w.tags) == 1


def test_isbn_from_the_kept_editions(w):
    w.book('First Man'); w.it['media']['metadata']['isbn'] = ''; assert w.go() == []  # no list kept: nobody is asked, nothing decided
    w.eds(ed('9780743256315')); assert w.go() == [{'isbn': '9780743256315'}] and w.out[0][1] == 'ebook_isbn_pub755' and w.got == ['item'] and E._EB_ISBN755 == {'9780743256315': {KEY}} and w.go() == []
    w.it['media']['metadata']['isbn'] = ''; w.it['media']['tags'] = ['lock_isbn']; assert w.go() == []


def test_whose_isbn_is_it_waits_for_an_answer(w):
    """The list does not have the book's number: only Hardcover knows whose it is. That answer is not kept -> no change; kept (another book's) -> as in the ordinary step."""
    w.book('First Man'); w.it['media']['metadata']['isbn'] = '9780316769488'; w.eds(ed('9780743256315')); assert w.go() == [] and 'hardcover' not in w.got
    k = hashlib.sha1(json.dumps([E.HC_OWN766, {'i13': '9780316769488', 'i10': E.isbn10_755('9780316769488')}], sort_keys=True, ensure_ascii=False).encode()).hexdigest()
    w.kept[k] = {'own': [{**ed('9780316769488', 'Little, Brown'), 'book_id': 99, 'book': {'title': 'The Catcher in the Rye'}}]}; assert w.go() == [{'isbn': '9780743256315'}]


def test_the_key_is_the_one_the_step_keeps_it_under(w):
    kept = {}; w.mp.setattr(E, 'answer_put855', lambda k, d, *a: kept.update({k: d})); w.mp.setattr(E, '_hc_live855', lambda *a: {'own': []}); w.mp.setattr(E, 'answer_get855', kept.get); E.hc_ask760(E.HC_OWN766, {'i13': '9780316769488', 'i10': E.isbn10_755('9780316769488')})
    kept[E.eds_key855(7)] = {'editions': []}; assert K.editions(E, {'isbn': '9780316769488'}, 7) == {'editions': [], 'own': []}


def test_a_text_that_needs_the_shop_waits(w):
    """'The Hero of Ages' ends in a list of books: the ordinary step asks Apple Books first, then takes the audiobook's paragraphs. Nobody is asked here, so neither is taken."""
    w.book('First Man'); w.it['media']['metadata']['description'] = 'Listen to the audiobook.'; w.eds(ed('9780743256315')); assert w.go() == [] and not {'apple', 'review'} & set(w.got)


# ---- F1663 years
def wd(q, y, label): return {'q': q, 'l': True, 'y': [y], 's': [], 'dy': 0, 'lb': [label]}


def years(w, **e): w.yc[KEY] = {'sig': A.YS.sig(A.year690_titles('First Man', 'First Man'), ['James R. Hansen']), **e}


def test_the_year_of_the_kept_answers(w):
    w.book('First Man', y=1986, ey=[1986] * 5); w.it['media']['metadata']['publishedYear'] = '1996'; assert w.go() == []  # Wikidata has not answered: no 'no'
    years(w, wd=[wd('Q1', 1986, 'first man')], wd_ts=1, ol={'y': 1986, 't': 'First Man'}, ol_ts=1); assert w.go() == [{'publishedYear': '1986'}] and w.got == ['item'] and w.go() == [] and not A.HC_STATE.get('quiet1660')


@pytest.mark.parametrize('lock', ['lock_year', 'lock_all', 'lock_metadata'])
def test_a_locked_year_stays(w, lock):
    w.book('First Man', y=1986, ey=[1986] * 5); w.it['media']['metadata']['publishedYear'] = '1996'; w.it['media']['tags'] = [lock]; years(w, wd=[wd('Q1', 1986, 'first man')], wd_ts=1); assert w.go() == []


def test_open_library_has_not_answered(w):
    """The ordinary step asks it when Hardcover's year is the earlier one: without that answer the year waits."""
    w.book('First Man', y=1980, ey=[1980] * 5); years(w, wd=[wd('Q1', 1986, 'first man')], wd_ts=1); assert w.go() == [] and not w.got


def test_a_translator_would_show_only_with_the_roles(w):
    """'The Psychology of Stupidity' (from the French): the kept answer from before F1351 names the authors only -> no year of Hardcover; with everybody's role it is taken, never with a translator."""
    w.it['media']['metadata']['publishedYear'] = '2020'; c = {'y': 2019, 'ey': [2019] * 4}; w.book('First Man', roles=(), **c); assert w.go() == []
    w.book('First Man', roles=(('James R. Hansen', 'author'), ('Liesl Schillinger', 'translator')), **c); assert w.go() == []
    w.book('First Man', **c); assert w.go() == [{'publishedYear': '2019'}] and w.got == ['item']


def test_the_language_of_an_edition_is_not_asked(w):
    """One edition of that year: hc_year_language_ok wants to know its language. Hardcover is shut in here, no answer = no year."""
    w.it['media']['metadata']['publishedYear'] = '2020'; w.book('First Man', y=2019, ey=[2019]); assert w.go() == [] and 'hardcover' not in w.got and not A.HC_STATE.get('no_answer828')


def test_hardcover_is_open_again_after_an_error(w):
    with pytest.raises(ZeroDivisionError):
        with K.quiet(A): assert A.hc_query('x') is None; 1 / 0
    assert not A.HC_STATE.get('quiet1660') and 'hardcover' not in w.got


def test_the_pass_does_it_for_every_finished_book(w):
    for f in ('fields_step733', 'series_step732'): w.mp.setattr(E, f, lambda *a, **k: False)
    w.mp.setattr(E, 'folder_mismatch', lambda it: ''); w.mp.setattr(A, 'OVERRIDES', {}); w.mp.setattr(A, 'DRY_RUN', False); w.mp.setattr(E, '_PROGRAM1291', {'fp': 'one'}); s, st = {'b': {'t': 1}}, {}; E.rules_pass1565([('nf', w.it)], s, {}, False, st)
    assert [u for u, _ in w.out] == [{'subtitle': 'The Life of Neil A. Armstrong'}] and st == {'kept1660': 1, 'rules': 1} and s['b']['rv'] == 'one'


def test_the_image_has_the_file():
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); assert all(' kept_answers.py ' in open(os.path.join(root, f)).read() for f in ('Dockerfile', '.github/workflows/docker.yml'))


def test_unknown_people_both_ways_the_same_year(w):
    """'Burning Chrome': nobody's role is kept, but Wikidata's entry of the collection and the editions decide, translated or not."""
    w.book('First Man', roles=(), y=1981, ey=[1981] * 3 + [1986] * 22 + [1995, 1996, 1998, 2011]); w.it['media']['metadata'].update(publishedYear='1982')
    years(w, wd=[wd('Q1', 1982, 'first man'), wd('Q2', 1986, 'first man')], wd_ts=1, ol={'y': 1986, 't': 'First Man'}, ol_ts=1); assert w.go() == [{'publishedYear': '1986'}] and w.go() == []


def test_a_question_left_open_is_no_answer(w):
    """Hardcover's year hangs on the language of its one edition: Open Library's year must not slip in meanwhile (the ordinary step would turn it round)."""
    w.it['media']['metadata']['publishedYear'] = '2020'; w.book('First Man', y=2019, ey=[2019]); years(w, wd=[], wd_ts=1, ol={'y': 2017, 't': 'First Man'}, ol_ts=1); assert w.go() == [] and A.HC_STATE['unasked1660']


def test_a_book_that_is_no_longer_the_match_gives_no_year(w):
    w.book('Second Light', y=1986, ey=[1986] * 5); w.it['media']['metadata']['publishedYear'] = '1996'; years(w, wd=[wd('Q1', 1986, 'first man')], wd_ts=1, ol=None, ol_ts=1); assert w.go() == []


@pytest.mark.parametrize('who', ['recorded', 'later', 'guard'])
def test_what_abs_update_would_refuse_is_no_change(w, who, caplog):
    """'Stephen Hawking: His Life and Work' 1991 -> 2019: its recording is older. abs_update takes the year out and answers True: a line in the log, a count and the listing with a year nobody wrote."""
    caplog.set_level(logging.INFO); w.it['media']['metadata']['publishedYear'] = '1991'; w.book('First Man', y=2019, ey=[2019] * 4)
    w.mp.setattr(E, 'recorded1404', lambda *a: 2011 if who == 'recorded' else None); w.mp.setattr(A, 'year_later1573', lambda *a: 'no' if who == 'later' else ''); w.mp.setattr(A, 'guard867', lambda k, u, *a: {} if who == 'guard' else u)
    assert w.go() == [] and w.got == [] and '2019' not in caplog.text and w.it['media']['metadata']['publishedYear'] == '1991'


def test_no_text_is_taken_away_without_a_better_one(w):
    """Another volume's text: the ordinary step takes it off and asks Apple Books in the same breath; here only when the kept record has the right one."""
    w.book('First Man'); w.mp.setattr(E, 'foreign_text830', lambda d, *a: 'Second Man' if 'Second Man' in str(d) else ''); w.it['media']['metadata']['description'] = 'Second Man. ' + TEXT; w.eds(ed('9780743256315')); assert w.go() == []
    w.eds(ed('9780743256315'), desc=TEXT); assert [list(u) for u in w.go()] == [['description']] and 'Second Man' not in w.out[0][0]['description'] and w.go() == []


def test_the_year_written_is_the_year_judged(w):
    """Nobody's role is kept: the record that was judged goes to the step that writes, not 'no record' (its rules without a record could pick another year)."""
    seen = []; real = E.year_step766; w.mp.setattr(E, 'year_step766', lambda i, k, em, tags, path, hc=None: seen.append(hc) or real(i, k, em, tags, path, hc))
    w.book('First Man', roles=(), y=1981, ey=[1981] * 3 + [1986] * 22 + [1995, 1996, 1998, 2011]); w.it['media']['metadata'].update(publishedYear='1982')
    years(w, wd=[wd('Q1', 1982, 'first man'), wd('Q2', 1986, 'first man')], wd_ts=1, ol={'y': 1986, 't': 'First Man'}, ol_ts=1); assert w.go() == [{'publishedYear': '1986'}] and seen[0]['id'] == 7


def test_the_label_follows_the_rating_line_of_the_same_turn(monkeypatch, tmp_path):
    """F1665: 'Ascension' had 4.4 in its text since the 22nd and the label 'Hardcover 4.2+' of the 21st: the labels were made before hc_step wrote the new line."""
    from test_f828_review_package13 import _World, _yit
    line = lambda v: A.build_description('A long tale.', {'Hardcover': {'val': v, 'count': 58, 'slug': 'x', 'url': 'https://hardcover.app/books/x', 'source': 'kept'}}, {})
    real, labels = E.tags_step752, []; w = _World(monkeypatch, tmp_path, [_yit('a', ['Hardcover 4.2+'], description=line(4.2))], {'L_a': {'id': 1}}); up = w.update
    def update(i, k, t, u, *a, **kw):
        if kw.get('tags') is not None: labels.append(kw['tags']); w.its[i]['media']['tags'] = kw['tags']
        return up(i, k, t, u, *a, **kw)
    monkeypatch.setattr(A, 'abs_update', update); monkeypatch.setattr(E, 'tags_step752', real); monkeypatch.setattr(E, '_AUDIO_BY750', {})
    monkeypatch.setattr(E, 'hc_step', lambda lid, iid, st: update(iid, 'L_a', 'Book a', {'description': line(4.4)})); w.run(); assert labels == [['Hardcover 4.4+']]


def test_what_the_proofs_took_off_is_not_given_back(monkeypatch):
    """'The Harlequin Tea Set': Hardcover says 'Hercule Poirot' #46, series_proofs1610.json says no. With the file loaded the missing series stays off; a run always loads it before the e-book task."""
    monkeypatch.setattr(E, 'A', A, raising=False); monkeypatch.setattr(E, 'lib_series_names732', lambda l: set())
    books = [('eb_x', 'The Harlequin Tea Set', ['Agatha Christie'], []), *((f'eb_{n}', t, ['Agatha Christie'], [('Hercule Poirot', str(n))]) for n, t in ((1, 'The Mysterious Affair at Styles'), (2, 'The Murder on the Links')))]
    hc = {'eb_x': ('The Harlequin Tea Set', 'Hercule Poirot #46')}; monkeypatch.setattr(E.SP, 'STATE', {}); assert E.missing_plan865(hc, books) == {'eb_x': ('Hercule Poirot', '46')}
    E.SP.STATE['eb_x'] = {'t': 'harlequin tea set', 'was': [['Hercule Poirot', '46']], 'now': [], 'by': []}; assert E.missing_plan865(hc, books) == {}
    src = open(A.__file__).read(); assert src.index('SP.load(sys.modules[__name__])') < src.index('ebook_meta.run_task(sys_.modules[__name__]')


def test_a_book_that_may_be_a_compilation_keeps_its_year(w):
    """F1597 'Rise of Empire' 2011: Hardcover's 2010 belongs to a novel in it. The kept record does not say 'compilation': where Open Library and an edition name the present year, it waits; without them the year is taken."""
    w.it['media']['metadata']['publishedYear'] = '2011'; w.book('First Man', y=2010, ey=[2010, 2010, 2010, 2011]); years(w, wd=[], wd_ts=1, ol={'y': 2011, 't': 'First Man'}, ol_ts=1); assert w.go() == []
    years(w, wd=[], wd_ts=1, ol=None, ol_ts=1); assert w.go() == [{'publishedYear': '2010'}]
