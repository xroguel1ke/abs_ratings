"""F1310: Apple Books as the last source of an empty e-book description. The entries are Apple's real answers of 2026-12-24 (texts shortened)."""
import copy, os, sys, time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pytest
import requests
import abs_ratings as A, apple_text as T, ebook_meta as E
E.A = A
LN = ['Fantasy', 'Books', 'Sci-Fi & Fantasy', 'Comics & Graphic Novels', 'Manga', 'Isekai Manga']; MANGA = ['Isekai Manga', 'Books', 'Comics & Graphic Novels', 'Manga', 'Action', 'Fantasy Manga']
HELL5 = ('After defeating a Demonic Deity and leading Rohzenheim to victory, the No-life Gamers now set their sights on the Rank S dungeon. Before they head to Baukis, though, Allen uses his new elven connections to arrange for '
         'the Gamers to graduate from the Academy early.\n<br /><br />\nChallenges and encounters galore await the No-life Gamers where all the world’s greatest fighters gather!')
HELL5M = 'Allen’s Academy life begins! And he has just one goal: to become stronger! To do so, he forms a party with Krena, Dogora, and Cecil, and together they set out to challenge the dungeons that lie around the city of the Academy.'
HELL4 = 'Diving straight into the Rohzenheim War! Rohzenheim, nation of the elves, is under attack by the Demon Lord Army and on the verge of falling. Allen and his friends race to the front, where an army of millions is waiting for them.'
PLOT = 'A young mage leaves her village and finds an old tower full of secrets. Every night the walls move, and the people who built them are not as dead as the stories say. She has seven days to learn their language before the gates close.'
LIFE = ("<b>FINALIST FOR THE PEN/E.O. WILSON LITERARY SCIENCE WRITING AWARD***A <i>NEW YORK TIMES</i> NOTABLE BOOK OF 2021***A <i>SCIENCE NEWS</i> FAVORITE BOOK OF 2021<br /><br />“Stories that both dazzle and edify… This book is not just about life, "
        "but about discovery itself.”&#xa0;—Siddhartha Mukherjee, <i>New York Times Book Review</i><br /></b><br />We all assume we know what life is, but the more scientists learn about the living world—from protocells to brains—the harder they find it is to "
        "locate life’s edge. <br /> &#xa0;<br /> <i>Life's Edge</i> is an utterly fascinating investigation that no one but one of the most celebrated science writers of our generation could craft. Zimmer leads us all the way into the labs of the researchers.")


def e(name, artist, desc=PLOT, genres=('Fantasy', 'Books'), **k): return {'kind': 'ebook', 'trackName': name, 'artistName': artist, 'description': desc, 'genres': list(genres), **k}


HELL = [e('Hell Mode (Manga): Volume 5', 'Hamuo', HELL5M, MANGA), e('Hell Mode: Volume 4', 'Hamuo', HELL4, LN), e('Hell Mode: Volume 5', 'Hamuo', HELL5, LN)]


class Shop:
    """requests.get of Apple: res = {(start of the term, country): [entry] or an HTTP status or an exception}"""
    def __init__(self): self.res, self.asked = {}, []

    def __call__(self, url, params=None, **k):
        assert url == 'https://itunes.apple.com/search' and params['entity'] == 'ebook'; self.asked.append((params['term'], params['country']))
        r = next((v for (t, c), v in self.res.items() if params['term'].startswith(t) and c in (params['country'], '*')), [])
        if isinstance(r, Exception): raise r
        class R: status_code = r if isinstance(r, int) else 200; json = lambda s: {'results': r}
        return R()


@pytest.fixture
def w(monkeypatch, tmp_path):
    class W: its, tags, wrote = {}, {}, []
    x = W(); x.its, x.wrote, x.shop, x.state, x.tmp, x.mp = {}, [], Shop(), {}, tmp_path, monkeypatch
    for n, v in dict(SCRIPT_DIR=str(tmp_path), DRY_RUN=False, MANUAL_FIELDS={}).items(): monkeypatch.setattr(A, n, v)
    monkeypatch.setattr(requests, 'get', x.shop); monkeypatch.setattr(E, 'APPLE_GAP', 0); monkeypatch.setattr(E, '_APPLE750', {'live': 0, 'last': 0.0, 'stopped': None})
    for n in ('_APPLEHITS770', '_APPLE853', '_EB_TEXT792', '_EB_INFO792', '_SIB1240'): monkeypatch.setattr(E, n, {})
    monkeypatch.setattr(E.CT, 'another_work', lambda *a: None); monkeypatch.setattr(E, 'full', lambda i: copy.deepcopy(x.its[i][1])); monkeypatch.setattr(A, 'undone_before', lambda k, f, v: x.undone); x.undone = False

    def write(iid, key, title, up, em, source, written=None, **k):
        x.wrote.append((iid, up['description'], source)); return True
    monkeypatch.setattr(A, 'abs_update', write)

    def add(i, title, author='Hamuo', series=(('Hell Mode', '5'),), lang='English', desc='', tags=(), sub='', **st):
        m = {'title': title, 'subtitle': sub, 'authorName': author, 'authors': [{'name': author}], 'series': [{'name': n, 'sequence': q} for n, q in series], 'language': lang, 'description': desc}
        x.its[i] = ('L', {'id': i, 'media': {'metadata': m, 'tags': list(tags)}}); x.state[i] = {'t': 1, **st}
    x.add = add

    def run(only=None, dry=False, new=True):
        if new: E._APPLEHITS770.clear(); E._APPLE853.clear(); E._APPLE750.update(live=0, stopped=None)
        st = {}; x.shop.asked.clear(); x.wrote.clear(); T.run(E, copy.deepcopy(list(x.its.values())), x.state, set(), dry, st, only); return st
    x.run = run; x.notes = lambda: A.rw_json(str(tmp_path / T.FILE)) or {}; return x


def test_the_light_novel_not_the_manga_nor_another_volume(w):
    w.add('a', 'Hell Mode: Volume 5'); w.shop.res[('Hell Mode', '*')] = HELL
    assert w.run() == {'apple1310': 1}; (i, d, src), = w.wrote
    assert src == 'ebook_apple1310' and '<p>After defeating a Demonic Deity' in d and d.count('<p>') == 2 and 'Academy life' not in d and w.shop.asked == [('Hell Mode: Volume 5 Hamuo', 'us')] and w.notes() == {}
    w.shop.res[('Hell Mode', '*')] = HELL[:2]; assert w.run() == {} and not w.wrote and w.shop.asked[-1][1] == 'gb' and w.notes()['L_a']['r'] == 'none'


def test_the_same_title_written_differently(w):
    w.add('a', 'Hell Mode 5'); w.shop.res[('Hell Mode', '*')] = HELL; assert w.run() == {'apple1310': 1} and 'Demonic Deity' in w.wrote[0][1]


@pytest.mark.parametrize('entry', [
    e('Death Valley', 'Melissa Broder'), e('Death Valley', 'William F. Nolan'),                                     # another author's book of the same name
    e('Death Valley: Books 1-3', 'KrazeKode'), e('Death Valley (Box Set)', 'KrazeKode'), e('Death Valley Collection', 'KrazeKode'), e('Rise of the Devourer: The Complete Series', 'KrazeKode'),
    e('Summary of Death Valley', 'KrazeKode'), e('Death Valley: Study Guide', 'KrazeKode'), e('Death Valley', 'KrazeKode & SparkNotes'), e('Death Valley Workbook', 'KrazeKode'),
    e('Death Valley: The Graphic Novel', 'KrazeKode'), e('Death Valley', 'KrazeKode', genres=['Manga', 'Books']), e('Death Valley 2', 'KrazeKode'), e('Death Valley: Volume 6', 'KrazeKode'),
    e('Death Valley', 'KrazeKode', 'Eine junge Magierin verlässt ihr Dorf und findet einen alten Turm voller Geheimnisse. Jede Nacht bewegen sich die Mauern, und die Erbauer sind nicht so tot, wie die Geschichten sagen. Sie hat sieben Tage Zeit.'),
    e('Death Valley', 'KrazeKode', kind='audiobook'), e('Death Valley', 'KrazeKode', 'This edition includes a table of contents. ' + PLOT), e('Death Valley', 'KrazeKode', 'A short line.'),
    e('Death Valley', 'KrazeKode', 'The Rise of the Devourer series follows a young mage who leaves her village. ' + PLOT), e('Death Valley', 'KrazeKode', PLOT + ' The third book of the series is here, and this third book ends it all.'),
    e('Death Valley', 'KrazeKode', PLOT + ' Do not miss Book 2 of Rise of the Devourer!'), e('Death Valley', 'KrazeKode', PLOT + ' Read by Travis Baldree, this audiobook is a joy.')])
def test_refused(w, entry):
    w.add('a', 'Death Valley', 'KrazeKode', [('Rise of the Devourer', '5')]); w.shop.res[('Death', '*')] = [entry]; w.run(); assert not w.wrote and 'L_a' in w.notes()


DE = 'Eine junge Magierin verlässt ihr Dorf und findet einen alten Turm voller Geheimnisse. Jede Nacht bewegen sich die Mauern, und die Erbauer sind nicht so tot, wie die Geschichten sagen. Sie hat sieben Tage Zeit, ihre Sprache zu lernen.'
B = lambda t, a, s=(), sub='', lang='english': {'title': t, 'sub': sub, 'authors': a if isinstance(a, list) else [a], 'series': list(s), 'lang': lang}
DUNE, HM, TW, DT = B('Dune', 'Frank Herbert', [('Dune', '1')]), B('Hell Mode', 'Hamuo', [('Hell Mode', '5')]), B('Tower', 'K K'), B('Der Turm', 'Ann Author', [('Turm', '1')], lang='german')
TRAPS = [(DUNE, 'Dune', 'Frank Herbert & Kevin J. Anderson', PLOT), (B('The Curious Incident', 'Mark Haddon'), 'The Curious Incident', 'Mark Haddon & Simon Stephens', PLOT), (B('The Curious Incident', 'Mark Haddon'), 'The Curious Incident', 'Paul Haddon', PLOT),
         *((DUNE, t, 'Frank Herbert', PLOT) for t in ('Dune: Young Readers Edition', 'Dune: Abridged Edition', 'Dune (Abridged)', 'Dune: Second Novel', 'Dune: The Prequel Story', 'Dune: A Short Story', 'Dune: The Screenplay', 'Dune: Part II')),
         *((DUNE, 'Dune', 'Frank Herbert', t) for t in ('The Dune series follows a young mage. ' + PLOT, 'Books 1-6 of Dune. ' + PLOT, 'This volume contains the novels Dune, Dune Messiah and Children of Dune. ' + PLOT, 'The first three novels of Dune in one volume. ' + PLOT, 'The sequel to Dune! ' + PLOT,
                                                       'The manga adaptation of the classic. ' + PLOT, 'An authorized comic adaptation of Dune. ' + PLOT, PLOT + ' Volume II of the saga.', PLOT + ' Includes 12 hours of listening.', 'This is a summary of Dune. ' + PLOT)),
         (HM, 'Hell Mode', 'Hamuo', PLOT), (TW, 'Tower: The Lost Story of Anna', 'K K', PLOT), (TW, "Tower: Anna's Tale", 'K K', PLOT),
         (DT, 'Der Turm', 'Ann Author', DE + ' Der zweite Band der Reihe.'), (DT, 'Der Turm', 'Ann Author', DE + ' Die Turm-Reihe umfasst die Bände 1 bis 3.'), (DT, 'Der Turm: Leseprobe', 'Ann Author', DE), (DT, 'Der Turm', 'Ann Author', 'Band 3 der Turm-Reihe. ' + DE)]


def both(w, b, entry):
    """The F1310 step and the older F770 one -> their texts"""
    w.shop.res = {(b['title'][:4], '*'): [entry]}; E._APPLEHITS770.clear(); t = T.find(E, b, lambda: True)[1]; E._APPLEHITS770.clear(); return t, E.apple_description770(b['title'], b['authors'], b['lang'], b['sub'], b['series'])


@pytest.mark.parametrize('b,name,artist,desc', TRAPS)
def test_review_traps_for_both_steps(w, b, name, artist, desc): assert both(w, b, e(name, artist, desc)) == ('', '')


@pytest.mark.parametrize('b,name,artist,desc', [(DUNE, 'Dune', 'Frank Herbert', PLOT), (DUNE, 'Dune: A Novel', 'Frank Herbert', PLOT), (DUNE, 'Dune: 50th Anniversary Edition', 'Frank Herbert', PLOT), (HM, 'Hell Mode: Volume 5', 'Hamuo', PLOT), (DT, 'Der Turm: Roman', 'Ann Author', DE),
    (B('Good Omens', ['Neil Gaiman', 'Terry Pratchett']), 'Good Omens', 'Terry Pratchett & Neil Gaiman', PLOT), (B('The Hobbit', 'J.R.R. Tolkien'), 'The Hobbit', 'J. R. R. Tolkien', PLOT), (B('Sapiens', 'Yuval Noah Harari', sub='A Brief History of Humankind'), 'Sapiens: A Brief History of Humankind', 'Yuval Noah Harari', PLOT)])
def test_review_the_right_book_for_both_steps(w, b, name, artist, desc): assert both(w, b, e(name, artist, desc)) == (f'<p>{desc}</p>',) * 2


def test_review_an_import_gives_up_at_the_first_time_out(w):
    for i in 'abcd': w.add(i, f'Tower {i}', 'Ann Author', [])
    w.shop.res = {('Tower', '*'): requests.Timeout()}; w.run(only=set('abcd')); assert len(w.shop.asked) == 1 and not w.notes(); w.run(); assert len(w.shop.asked) == 3


def test_the_control_for_the_refused_ones(w):
    w.add('a', 'Death Valley', 'KrazeKode', [('Rise of the Devourer', '5')])
    for x in (e('Death Valley', 'KrazeKode'), e('Death Valley: A LitRPG Adventure', 'KRAZEKODE'), e('Death Valley (Rise of the Devourer Book 5)', 'KrazeKode', PLOT + ' The fifth book of the series.')):
        w.shop.res[('Death', '*')] = [e('Death Valley', 'Melissa Broder', 'x' + PLOT), x]; assert w.run() == {'apple1310': 1}


def test_one_text_for_all_volumes(w):
    w.add('a', 'Blood and Gold', 'Luke Chmilenko', [("Immortal's Ascent", '4')]); w.shop.res[('Blood', '*')] = [e('Blood and Gold', 'Luke Chmilenko'), e('War and Wrath', 'Luke Chmilenko')]
    w.run(); assert not w.wrote and 'the same text' in w.notes()['L_a']['r']
    w.shop.res[('Blood', '*')] = [e('Blood and Gold', 'Luke Chmilenko')]; E._EB_TEXT792[('L', E.text_key792(PLOT))] = {'L_z'}; E._EB_INFO792['L_z'] = 'War and Wrath'; w.tmp.joinpath(T.FILE).unlink()
    w.run(); assert not w.wrote and 'another volume here' in w.notes()['L_a']['r']  # the library has it on another volume


def test_text_of_another_book(w):
    w.add('a', 'In the City of Men', 'Robin Hobb', []); w.shop.res[('In the', '*')] = [e('In the City of Men', 'Robin Hobb', 'SHIP OF MAGIC is the first part of the Liveship Traders. ' + PLOT)]
    w.run(); assert not w.wrote and 'SHIP OF MAGIC' in w.notes()['L_a']['r']


def test_awards_and_praise_go(w):
    w.add('a', "Life's Edge", 'Carl Zimmer', []); w.shop.res[('Life', 'us')] = [e("Summary of Carl Zimmer's Life's Edge", 'Everest Media'), e("Life's Edge", 'Carl Zimmer', LIFE, ['Life Sciences'])]
    w.run(); d = w.wrote[0][1]
    assert 'FINALIST' not in d and 'Mukherjee' not in d and '***' not in d and '<p>We all assume' in d and "<i>Life's Edge</i>" in d and 'xa0' not in d and '\xa0' not in d and d.count('<b>') == d.count('</b>') == 0
    assert T.text(E, PLOT + '<br><br>“Captivating from the first page to the last.” —Library Journal<br><br>Praise for The Tower:', 'English') == f'<p>{PLOT}</p>'
    assert not T.praise('“You will die,” he said — and the tower fell. She ran for her life.') and not T.praise('') and T.praise('<i>New York Times</i> Bestseller')
    assert T.blocks('one\n\ntwo') == ['one', 'two'] and T.blocks('<b>A<br><br>B</b> c') == ['<b>A</b>', '<b>B</b> c'] and T.blocks('') == []


def test_never_over_a_text_nor_a_lock_nor_your_own_value(w):
    w.shop.res[('Hell Mode', '*')] = HELL
    w.add('full', 'Hell Mode: Volume 5', desc='<p>Mine.</p>'); w.add('l1', 'Hell Mode: Volume 5', tags=['lock_description']); w.add('l2', 'Hell Mode: Volume 5', tags=['lock_all']); w.add('new', 'Hell Mode: Volume 5', t=0); w.add('mm', 'Hell Mode: Volume 5', mm=2)
    w.add('man', 'Hell Mode: Volume 5'); A.MANUAL_FIELDS['L_man'] = {'description': 1}; assert w.run() == {} and not w.shop.asked
    w.its.clear(); w.add('a', 'Hell Mode: Volume 5'); late = copy.deepcopy(w.its['a']); late[1]['media']['metadata']['description'] = 'You wrote this a minute ago.'
    w.mp.setattr(E, 'full', lambda i: late[1]); assert w.run() == {} and not w.wrote
    w.mp.setattr(E, 'full', lambda i: copy.deepcopy(w.its[i][1])); w.undone = True; assert w.run() == {} and not w.wrote and w.notes()['L_a']['r'] == 'undone by you'; w.run(); assert not w.shop.asked


def test_the_rating_lines_stay(w):
    old = A.build_description('', {'Hardcover': {'val': 4.0, 'count': 6, 'url': 'https://hardcover.app/books/x'}}, {}); assert 'Hardcover (6)' in old
    w.add('a', 'Hell Mode: Volume 5', desc=old); w.shop.res[('Hell Mode', '*')] = HELL; w.run(); assert 'Hardcover (6)' in w.wrote[0][1] and 'Demonic Deity' in w.wrote[0][1]


def test_not_found_waits_an_outage_does_not(w):
    w.add('a', 'Gun Blade', 'Rick Scott', [('Crystal Shards Online', '4')]); w.run(); assert len(w.shop.asked) == 2 and w.notes()['L_a']['r'] == 'none'; w.run(); assert not w.shop.asked
    n = w.notes(); n['L_a']['t'] -= 31 * 86400; A.rw_json(str(w.tmp / T.FILE), n); w.run(); assert len(w.shop.asked) == 2
    w.its['a'][1]['media']['metadata']['title'] = 'Gunblade'; w.run(); assert len(w.shop.asked) == 2  # a corrected title asks at once
    for bad in (403, 429, 500, requests.ConnectionError('x')):
        w.tmp.joinpath(T.FILE).unlink(missing_ok=True); w.shop.res = {('Gun', '*'): bad}; w.run(); assert not w.notes() and len(w.shop.asked) == 1, bad
    w.shop.res = {('Gun', 'us'): [], ('Gun', 'gb'): 403}; w.run(); assert not w.notes()  # the second shop did not answer: not 'not found'


def test_a_block_ends_it_for_the_run_and_the_budget(w):
    for i in range(30): w.add(f'b{i:02}', f'Tower {chr(65 + i % 26)}{i}', 'Ann Author', [])
    w.shop.res = {('Tower', '*'): 429}; w.run(); assert len(w.shop.asked) == 1 and not w.notes()
    w.shop.res = {('Tower', '*'): requests.Timeout()}; w.run(); assert len(w.shop.asked) == 3 and not w.notes()
    w.shop.res = {}; w.run(); assert len(w.shop.asked) == T.PER_RUN and len(w.notes()) == T.PER_RUN // 2; first = set(w.notes()); w.run(); assert len(w.notes()) == T.PER_RUN and first < set(w.notes())  # the next run goes on


def test_an_answer_that_is_here_is_not_asked_for_again(w):
    w.add('a', 'Hell Mode: Volume 5'); w.shop.res[('Hell Mode', '*')] = HELL; w.shop.asked.clear(); assert E.apple_hits770('Hell Mode: Volume 5', ['Hamuo'], 'english') == [] and len(w.shop.asked) == 1  # the cover search still refuses it as a comic
    assert w.run(new=False) == {'apple1310': 1} and not w.shop.asked
    E._APPLEHITS770.clear(); E._APPLE853[('ebook', 'Hell Mode: Volume 5', 'Hamuo', 'english')] = HELL; assert w.run(new=False) == {'apple1310': 1} and not w.shop.asked


def test_german_shop_and_language(w):
    w.add('a', 'Der Turm', 'Ann Author', [], lang='German'); w.shop.res[('Der Turm', 'de')] = [e('Der Turm', 'Ann Author', PLOT)]; w.run(); assert w.shop.asked == [('Der Turm Ann Author', 'de')] and w.notes()['L_a']['r'] == 'another language'


def test_only_the_new_books_of_an_import_and_a_test_run(w):
    w.add('a', 'Hell Mode: Volume 5'); w.add('b', 'Hell Mode: Volume 4', series=[('Hell Mode', '4')]); w.shop.res[('Hell Mode', '*')] = HELL
    assert w.run(only={'b'}) == {'apple1310': 1} and [x[0] for x in w.wrote] == ['b'] and 'Rohzenheim War' in w.wrote[0][1]
    assert w.run(dry=True) == {'apple1310': 2} and not w.wrote and not w.notes(); w.shop.res = {}; w.run(dry=True); assert not w.notes()


def test_one_broken_answer_never_stops_the_others(w):
    w.add('a', 'Broken', 'Ann Author', []); w.add('b', 'Hell Mode: Volume 5'); w.shop.res = {('Broken', '*'): [e('Broken', 'Ann Author', genres=()), {'kind': 'ebook', 'trackName': None}, 'x'], ('Hell', '*'): HELL}
    w.mp.setattr(T, 'text', (lambda f: lambda E_, d, l: 1 / 0 if d == PLOT else f(E_, d, l))(T.text)); assert w.run() == {'apple1310': 1} and w.wrote[0][0] == 'b'


def test_it_stands_behind_every_step_that_cleans_a_title_and_runs_after_an_import():
    s = open(E.__file__, encoding='utf-8').read(); i = s.index('apple_text.run(sys.modules'); assert s.index('clean_titles_pass879(all867_()') < i < s.index('import stock_check\n') and '    if not new_only or fresh_ or new3608_:\n        # F1310' in s
