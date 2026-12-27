"""F1490-F1494 (2026-12-25, first night of F1290's pass: 4 of 5 finds false): a list of the author's books, a broken title page and a chapter called like the book are no second book; false finds go away by themselves. All books are made up."""
import json, os, sys, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pytest
import abs_ratings as A, brake as B, ebook_content as C
from test_f1000_ebook_content import NOW, book, w  # noqa: F401
from test_f1290_several_books import ALONE, AU, BOTH, CON, DEVIL, EAGLE, FRONT, TOCS, epub, novel, three, tp
from test_f1290_night_pass import DAY, GOOD, _old, n  # noqa: F401

OURS, ONE, THREE = EAGLE['t'], 'Touch the Ember', 'Confessional'
THIRD = book('c', 'Confessional', AU, [('Liam Darrow', '3')]); L3 = C.Library([EAGLE, DEVIL, THIRD])
P = lambda *x: ''.join(f'<p>{y}</p>' for y in x)
def look(parts, b=EAGLE, lib=L3, **k):
    d = C.read(epub(parts, **k)); r = C.judge(d, b, lib); assert C.judge(C.unpack(C.pack(d)), b, lib)['v'] == r['v']; return 'wrong' if r['v'] == 'wrong' else 'question' if r.get('many') else 'none'


# ---- F1490: lists
HEADS = [('ALSO BY JACK HARGROVE',), ('BOOKS BY JACK HARGROVE', 'The Liam Darrow Series'), ('Jack Hargrove', 'Also available'), ('Other Titles',), ('By the same author',), ('Weitere Bücher von Jack Hargrove',), ('Vom selben Autor',), ('Von Jack Hargrove sind bereits erschienen',),
         ('The Novels of Jack Hargrove',), ('The Liam Darrow Series',), ()]
@TOCS
@pytest.mark.parametrize('head', HEADS)
def test_novellas_behind_a_list(toc, head):
    """'Sparring Partners': the list, a title page that is a picture, three novellas that count from 1, the last one is called like the book."""
    b = {**EAGLE, 'sub': 'Novellas'}; front = [('Also by', P(*head, ONE, THREE, 'The Iron Winter', 'A Quiet Harbour')), ('Title Page', '<p></p>'), ('Copyright', P('Copyright © 2022 by Jack Hargrove', 'All rights reserved.')), ('Contents', P('Contents', 'Homeward', 'Plum Moon', OURS))]
    for x in (b, EAGLE): assert look([novel(t, label='({})') for t in ('Homeward', 'Plum Moon', OURS)], x, toc=toc, before=front) == 'none'


@TOCS
def test_list_and_a_chapter_called_like_the_book(toc):
    """'The Thief's Daughter': chapter 20 has the title of the book. Also with other books the library does not have, and one listed book only."""
    own = novel('', 400_000, 42)[1]; own = [(x, p.replace('<h2>Chapter 20</h2>', f'<p>CHAPTER TWENTY</p><p>{OURS}</p>')) for x, p in own]; head = 'BOOKS BY JACK HARGROVE'
    for page in ((head, 'The Liam Darrow Series', ONE, OURS, THREE), (head, ONE), (ONE, THREE), (ONE, OURS), (AU, ONE, *(f'The {x} Lantern' for x in 'Red Blue Green White Black Brass Paper Silver'.split()))):
        assert look([('', own)], toc=toc, before=[('Title', P(*page)), ('Copyright', P('Copyright © 2016 Jack Hargrove')), ('Dedication', P('To Victoria'))]) == 'none', page


def test_a_table_of_contents_made_from_the_list():
    own = novel('', 400_000, 42)[1]; f = [('Books by', P('BOOKS BY JACK HARGROVE'))]; page = ('', [(x, P(f'BOOKS BY {AU}', ONE, THREE, OURS)) for x in ('Books by',)])
    d = C.read(epub([page, ('', own)], toc='flat', before=f)); p = next(q for q, _, _, L in d['map']['pg'] if len(L) == 4); d['map']['toc'][1:1] = [[1, x, p] for x in (ONE, THREE)]; assert C.several(d, EAGLE, L3) is None


@TOCS
def test_real_collections_with_lists_stay(toc):
    """'The Eagle Has Landed': lists before, between and behind the novels, one page that names all three."""
    also = ('Also by', P(f'Also by {AU}', ONE, THREE, 'The Iron Winter')); box = ('Title', P('The Heron Has Landed, Touch the Ember, and Confessional', AU)); parts = []
    for t in (OURS, ONE, THREE): x, ps = novel(t, **tp(t), **CON); parts.append((x, [*ps, also]))
    for lib in (ALONE, BOTH, L3): x = 'question' if lib is ALONE and toc in ('titles', 'none') else 'wrong'; assert look(parts, lib=lib, toc=toc, before=[box, also], after=[also]) == x and look(parts, DEVIL, lib, toc=toc, before=[box, also]) == ('wrong' if lib is ALONE else x)   # F1540


def test_a_novel_that_begins_with_such_words_is_no_list():
    assert look([novel(OURS, **tp(OURS), **CON), novel('Other Voices from Home', **tp('Other Voices from Home'), **CON)], lib=C.Library([EAGLE, book('o', 'Other Voices from Home', AU)])) == 'wrong'


# ---- F1491: our own title page
@TOCS
@pytest.mark.parametrize('b', [{}, {'ser': []}])
def test_series_line_broken_in_two(toc, b):
    """'The Violent Stones': 'The Violent / Stones / Otherworldly / Anarchist / Book Five / Dreamer's Riot'."""
    x = {**book('v', 'The Violet Stones', AU, [('Otherworldly Hermit', '5')]), **b}; page = P('The Violet', 'Stones', 'Otherworldly', 'Hermit', 'Book Five', AU); own = novel('', 600_000, 34)[1]
    own[17] = (own[17][0], own[17][1] + '<h3>The Violet Stones</h3><p>and so on</p>')
    assert look([('', own)], x, C.Library([x, EAGLE]), toc=toc, before=[('Title', page), ('Copyright', P('Copyright © 2026')), ('Contents', P('CONTENTS'))]) == 'none'
    if not b: assert look([('', own)], x, C.Library([x, EAGLE]), toc=toc, before=[('Title', P('Otherworldly', 'Hermit', 'Book Five', AU)), ('Copyright', P('Copyright © 2026')), ('Contents', P('CONTENTS'))]) == 'none'


# ---- F1492 / F1493: whose text is it
def test_chapter_numbers_above_twenty():
    for x, q in (('CHAPTER THIRTY-TWO The King’s Traitor', 32), ('Forty', 40), ('Chapter Twenty One', 21), ('Chapter Twenty', 20), ('Chapter 32', 32), ('Twenty Thousand Leagues', None), ('Thirty Days of Night', None), ('Chapter and Verse', None)): assert C.chapter_number(x) == q, x


def test_the_text_before_the_middle_of_our_chapters_is_ours():
    """A title in the table of contents that belongs to nothing (a picture page), then our chapters 1 to 40; ours is named only in the middle."""
    own = novel('', 400_000, 40)[1]; own.insert(19, (OURS, P(OURS))); assert look([('', own)], toc='flat', before=[(ONE, '<p>.</p>'), ('Title Page', P('Title Page')), ('Copyright', P('Copyright © 2016'))]) == 'none'


def test_a_line_alone_is_no_order():
    """A page with one known title and nothing else, the file's own front matter behind it: chapters that begin again make it a question at most."""
    f = [('Cover', P(ONE)), ('Copyright', P('Copyright © 2016')), ('Dedication', P('Dedication'))]
    assert look([novel('', page=()), novel(OURS, **CON)], toc='none', before=f) != 'wrong' and look([novel('', label='The {}th Evening'), novel(OURS, label='The {}th Evening', **CON)], toc='none', before=f) == 'none'


# ---- F1494: the finds of the night with the faulty rule
def _faulty(n, wrong, good, hold=()):
    """The state the old rule left: finds for real collections and for sound books, each with its digest."""
    n.go(); _old(n, wrong + good, wrong=range(wrong)); n.go('r2'); s = n.state(); F = []
    for i in range(wrong + good):
        k = f'L_o{i:02}'; e = s['books'][k]
        if i >= wrong: e.update(v='wrong', why='file holds 2 books: Touch the Ember; ' + OURS, dg=C.pack(C.read(__import__('io').BytesIO(GOOD))))
        e['m'] = e['m'].split(':')[0] + ':2.5'; e.pop('hold', None); o = 'noted' if i in hold else 'ordered'
        if i in hold: e['hold'] = 1
        F.append({'t': int(time.time()), 'k': k, 'n': OURS, 'au': AU, 'was': 'right', 'o': o, 'why': e['why']})
    s['finds'] = F; A.rw_json(str(n.tmp / C.FILE), s); n.read()
    A.rw_json(str(n.tmp / B.FILE), {'rules': {C.RULE: {'wave': 'r2', 'since': time.strftime('%Y-%m-%d %H:%M'), 'limit': 8, 'ex': [], 'keys': [f'L_o{i:02}' for i in hold]}} if hold else {}, 'reopen': []})


def test_false_orders_are_withdrawn_without_reading(n):
    _faulty(n, 1, 3); n.mp.setattr(C, 'night', lambda now=None: False); n.go('r3', new_only=True); s = n.state()
    assert n.read() == ['o00'] and n.orders() - {'bad'} == {'o00'} and [x['o'] for x in s['finds']] == ['ordered'] + ['withdrawn'] * 3                 # only the true one is read again: an order needs the file
    assert all(s['books'][f'L_o0{i}']['v'] == 'right' and 'why' not in s['books'][f'L_o0{i}'] for i in (1, 2, 3)) and not any(f'L_o0{i}|text' in n.json('ebook_review.json') for i in (1, 2, 3)) and not any(s['tries'].get(n.its[f'o0{i}']['path']) for i in (1, 2, 3))
    assert n.text().count('WITHDRAWN') == 3 and n.text().count('ORDERED') == 1; a = n.state(); n.go('r4', new_only=True); assert n.state() == a and not n.read()


def test_withdrawn_orders_leave_room_under_the_brake(n):
    """8 orders, 6 of them false (o05-o10), 3 true finds held (o00-o02): they are ordered in the first run, and the entry of the brake is gone."""
    _faulty(n, 5, 6, hold=(0, 1, 2)); n.go('r3', new_only=True); s = n.state(); assert n.orders() - {'bad'} == {f'o0{i}' for i in range(5)} and not any(e.get('hold') for e in s['books'].values()) and 'again' not in s and C.RULE not in n.json(B.FILE)['rules']
    r = n.json('ebook_review.json'); assert not any('only noted' in x['reason'] for x in r.values())


def test_the_limit_holds_for_the_rest(n):
    n.mp.setattr(C, 'STOCK_ORDERS', 3); _faulty(n, 6, 2, hold=(0, 1, 2, 3, 4)); n.go('r3', new_only=True); assert n.orders() - {'bad'} == {'o05', 'o00', 'o01'} and sum(bool(e.get('hold')) for e in n.state()['books'].values()) == 3 and n.json(B.FILE)['rules'][C.RULE]['wave'] == 'r3'


def test_a_discarded_brake_stays(n):
    _faulty(n, 2, 2, hold=(0, 1)); A.rw_json(str(n.tmp / 'review_decisions.json'), {f'brake|{B.entry_key(C.RULE)}|r2': {'action': 'reject', 'ts': time.strftime('%Y-%m-%dT%H:%M:%S')}}); n.go('r3', new_only=True); assert not n.orders() - {'bad'} and n.state()['books']['L_o00']['hold']


def test_no_time_for_all_of_them(n):
    """Held finds not judged again yet wait for the next run."""
    _faulty(n, 3, 2, hold=(0, 1, 2)); v = C.Check.verdict; done = []
    def slow(s, k, d):
        if len(done) == 2 and k not in done: raise KeyboardInterrupt
        done.append(k); return v(s, k, d)
    s = n.state(); [s['books'][f'L_o0{i}'].update(w=int(time.time())) for i in (1, 2)]; A.rw_json(str(n.tmp / C.FILE), s); n.go('r3', new_only=True)
    assert n.orders() - {'bad'} == {'o00'} and n.state()['again']; s = n.state(); [s['books'][f'L_o0{i}'].pop('w') for i in (1, 2)]; A.rw_json(str(n.tmp / C.FILE), s); n.go('r4', new_only=True); assert n.orders() - {'bad'} == {'o00', 'o01', 'o02'} and 'again' not in n.state()


def test_a_question_without_digest_is_read_once_at_night(n):
    n.go(); _old(n, 2); n.go('r2'); s = n.state(); s['books']['L_o00'].update(v='unclear', many='file holds 2 books: x; y', why='x'); s['finds'] = [{'t': int(time.time()), 'k': 'L_o00', 'n': OURS, 'au': AU, 'was': 'right', 'o': 'question', 'why': 'x'}]; s['open'] = {'v': '2.1.1', 'n': 0}; s['night'] = {}
    A.rw_json(str(n.tmp / C.FILE), s); n.read(); assert C.open_work(s); n.mp.setattr(C, 'night', lambda now=None: False); n.go('r3'); assert not n.read() and 'L_o00|several' in n.json('ebook_review.json')
    n.mp.setattr(C, 'night', lambda now=None: True); n.go('r4'); assert n.read() == ['o00'] and n.state()['finds'][0]['o'] == 'withdrawn' and not C.open_work(n.state()); n.go('r5'); assert not n.read() and 'L_o00|several' not in n.json('ebook_review.json')


def test_a_question_keeps_its_digest(n):
    n.go(); _old(n, 1); n.abs.files['o00'] = epub(three(size=60_000, **FRONT)).read(); n.go('r2'); e = n.state()['books']['L_o00']; assert e['many'] and e['dg'] and e['mj'] == C.JUDGE; n.go('r3'); assert n.state()['books']['L_o00']['dg'] and not n.state()['finds'][0]['o'] == 'withdrawn'


# ---- F1495: what the review found
CP = ('Copyright', P('Copyright © 2016 by Jack Hargrove', 'All rights reserved.'))
@TOCS
@pytest.mark.parametrize('label', ['A Sample of Touch the Ember', 'Turn the page for Touch the Ember', 'Keep reading for Touch the Ember', 'The First Chapters of Touch the Ember', 'Vorschau'])
def test_a_long_sample_is_no_order(toc, label):
    """A sample of 110,000 letters behind a short novel, not called 'excerpt'."""
    end = (label, [('Title Page', P(f'<b>{label}</b>')), ('Title Page', P(ONE, AU)), *novel('', 110_000, 8)[1]]); assert look([novel('', 160_000), end], toc=toc, before=[('Title Page', P(OURS, AU)), CP]) != 'wrong'


def test_sample_words_in_a_title_are_no_sample(): assert look([novel(OURS, **tp(OURS)), novel('Turn the Page', **tp('Turn the Page'))], lib=C.Library([EAGLE, book('s', 'Turn the Page', AU)])) == 'wrong'


@TOCS
def test_our_first_chapter_has_no_heading(toc):
    """Behind a novel of 12 chapters ours begins with 'Chapter 2': its text is not the end of the other one (chapter 20 behind 19 is)."""
    assert look([novel(ONE, page=(ONE, AU)), (OURS, [('Title Page', P(OURS, AU)), *novel('', first=2)[1]])], toc=toc, before=[CP]) != 'none'


@TOCS
def test_second_volume_of_a_series_called_like_the_first_book(toc):
    """'The Slow Cleric / Volume 2' begins with the title of volume 1, 'The Slow Cleric'; 'Dunmore / Messiah' with 'Dunmore'."""
    for t, two, page in (('The Slow Cleric', 'The Slow Cleric: Volume 2', ('The Slow Cleric', 'Volume 2')), ('Dunmore', 'Dunmore Messiah', ('Dunmore', 'Messiah'))):
        a, b = (book(i, x, AU, [(t, i)]) for i, x in (('1', t), ('2', two))); assert look([novel(t, page=(t, AU)), novel(two, page=(*page, AU))], a, C.Library([a, b]), toc=toc) == 'wrong', t


@TOCS
def test_title_pages_that_look_like_lists(toc):
    """'Novel by' is no heading of a list, nor are the places of a publisher eight titles."""
    for more in (('Novel by', AU), (AU, 'Harbour House', 'New York', 'London', 'Toronto', 'Sydney', 'Auckland', 'Boston', 'Johannesburg', 'Mumbai')): assert look([novel(t, page=(t, *more)) for t in (OURS, ONE)], toc=toc) == 'wrong', more


def test_an_order_that_is_only_a_question_now(n):
    _faulty(n, 0, 1); f = C.judge; n.mp.setattr(C, 'judge', lambda d, b, l: {'v': 'unclear', 'why': 'file holds 2 books: x; y', 'ev': {}, 'many': True} if b['id'] == 'o00' else f(d, b, l)); n.go('r3', new_only=True); s = n.state()
    assert s['finds'][0]['o'] == 'question' and 'o00' not in n.orders() and 'L_o00|several' in n.json('ebook_review.json') and 'QUESTION' in n.text()


def test_a_find_that_goes_without_a_repaired_rule_does_not_open_the_brake(n):
    """A faulty rule, 8 orders of yesterday, others held: one find goes because its title is another one now. No eight more orders for that."""
    n.go(); _old(n, 12, wrong=range(12)); n.go('r2'); n.go('r2b'); assert len(n.orders() - {'bad'}) == 8; s = n.state(); [x.update(t=x['t'] - 90000) for x in s['finds']]; A.rw_json(str(n.tmp / C.FILE), s); a = n.orders()
    n.its['o00']['media']['metadata']['title'] = 'The Heron Has Landed, Touch the Ember and Confessional'; n.go('r3', new_only=True); s = n.state()
    assert s['finds'][0]['o'] == 'withdrawn' and n.orders() == a - {'o00'} and sum(bool(e.get('hold')) for e in s['books'].values()) == 4 and 'wave' in n.json(B.FILE)['rules'][C.RULE] and 'again' not in s


def test_a_find_that_cannot_be_read_does_not_keep_the_brake_open(n):
    """Limit reached again while one held find still waits: the rest stays held, and the state is not written in every run."""
    n.mp.setattr(C, 'STOCK_ORDERS', 3); _faulty(n, 7, 2, hold=(0, 1, 2, 3, 4)); s = n.state(); s['books']['L_o04']['w'] = int(time.time()); A.rw_json(str(n.tmp / C.FILE), s)
    n.go('r3', new_only=True); assert len(n.orders() - {'bad'}) == 3; n.go('r4', new_only=True); a = n.state(); assert 'again' not in a and a['books']['L_o04']['hold']; n.go('r5', new_only=True); assert n.state() == a and len(n.orders() - {'bad'}) == 3


def test_a_kept_digest_of_a_sound_book_may_become_a_question(n):
    """A new book judged 'right' by the old rule, a question by today's: it was only marked as judged and the question was lost."""
    n.go(); k = 'L_new' if 'L_new' in n.state()['books'] else next(k for k, e in n.state()['books'].items() if e['v'] == 'right'); s = n.state(); d = C.read(epub(three(size=60_000, **FRONT))); n.its[k[2:]]['addedAt'] = NOW; s['books'][k].update(dg=C.pack(d), m='x:2.5', s=C.Check.sig(n.its[k[2:]])); A.rw_json(str(n.tmp / C.FILE), s)
    m = n.its[k[2:]]['media']['metadata']; m.update(title=OURS, authorName=AU, description='', seriesName=''); n.go('r2', new_only=True); assert n.state()['books'][k].get('many')


@TOCS
def test_coming_soon_between_two_novels(toc): assert look([(x, [('Title Page', P(x, AU)), CP, *novel(x)[1], ('Coming Soon', P('Coming Soon', y))]) for x, y in ((OURS, ONE), (ONE, THREE), (THREE, 'More'))], toc=toc) == 'wrong'


def test_f2950_a_new_find_beside_a_withdrawn_one_is_said(n, caplog):
    """One order goes, another book of the same pass is newly a question: the log says it, and the next runs are silent."""
    _faulty(n, 0, 2); s = n.state(); s['books']['L_o01'].update(v='right'); s['books']['L_o01'].pop('why', None); s['finds'] = [x for x in s['finds'] if x['k'] == 'L_o00']; A.rw_json(str(n.tmp / C.FILE), s)
    f = C.judge; n.mp.setattr(C, 'judge', lambda d, b, l: {'v': 'unclear', 'why': 'file holds 2 books: x; y', 'ev': {}, 'many': True} if b['id'] == 'o01' else f(d, b, l)); caplog.set_level('INFO'); caplog.clear(); n.go('r3', new_only=True)
    assert 'found in this pass: 1' in caplog.text and [x['o'] for x in n.state()['finds'] if x['k'] == 'L_o01'] == ['question']
