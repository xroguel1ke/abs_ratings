"""F3346 (2026-12-29): what a wrong edition left behind. F3347: houses that only make recordings. F3348: our own override goes with its ASIN. F3349: the same unknown reader in two books of one author. No network."""
import json, os, sys
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import abs_ratings as A
import spoken_check as SC
import spoken_narrators as SN
from test_f1280_spoken_check import AU, KAY, WOLF, lab, wolf  # noqa: F401
from test_f957_spoken_narrators import lib  # noqa: F401

WEYRS = ('All the Wears of Pern, by Ann McCaffrey, read by Mark Rolston. The Ivis felt its senses responding to a renewal of power.', 'So Jackson and Ruth turned back to Cove Hold. of side 20. Copyright, 1995. The Publishing Mills, Inc.')
DOLPHINS = ('The Dolphins of Perne by Ann McCaffrey read by Mark Rolston Prologue 102 years after landing Kibbe gave the bell rope one last pull', 'and the others drained their glasses to that toast. of side 12. Copyright 1994, The Publishing Mills')


def pern(lab, one=1099, two=659, second=DOLPHINS, author='Anne McCaffrey', name=('Mark Rolston',)):
    a = lab.book('w', 'All the Weyrs of Pern', 'Anne McCaffrey', ['Mel Foster'], asin='B002V5CHNA', mins=one, file_mins=950.2, publisher='Brilliance Audio', isbn='9780593022245'); lab.say('w', *WEYRS, ['Mark Rolston'], model='small')
    b = lab.book('d', 'The Dolphins of Pern', author, ['Mel Foster'], asin='B002V1NFYY', mins=two, file_mins=529, publisher='Brilliance Audio', isbn='9781491513514'); lab.say('d', *second, list(name), model='small'); return a, b


@pytest.fixture(autouse=True)
def nobody(monkeypatch): monkeypatch.setattr(SN, 'edition2787', lambda *a: {}); monkeypatch.setattr(SN, 'ask', lambda *a, **k: {'q': 'x', 'p': []})


# ---- F3349
def test_two_books_name_the_same_unknown_reader(lab):
    a, b = pern(lab); got = lab.run()
    for i in 'wd': assert got[(i, 'narrators')] == ['Mark Rolston'] and got[(i, 'asin')] == '' and got[(i, 'isbn')] == '' and got[(i, 'publisher')] == 'The Publishing Mills'
    assert SN.refuted(a) == {'B002V5CHNA'} and SN.refuted(b) == {'B002V1NFYY'} and lab.run() == {}


def test_a_complete_reading_is_ordered_no_more(lab, monkeypatch, tmp_path):  # both stood on the redownload list since 2026-11-29: 'about 149 min shorter than Audible's edition'
    monkeypatch.setattr(A, 'REDOWNLOAD_FILE', str(tmp_path / 'rd')); a, b = pern(lab); o = lambda k, x: {'key': k, 'title': 'T', 'kind': 'incomplete', 'candidate': '149', 'status': 'open'}
    A.rw_json(A.REDOWNLOAD_FILE, {k: {'asin': x, 'kind': 'incomplete', 'missing_min': n} for k, x, n in ((a, 'B002V5CHNA', 149), (b, 'B002V1NFYY', 130))}); A.rw_json(A.REVIEW_FILE, [o(a, 1), o(b, 2)])
    for _ in range(2):
        lab.run(); assert not A.rw_json(A.REDOWNLOAD_FILE) and not [x for x in A.rw_json(A.REVIEW_FILE) if x['status'] == 'open']


@pytest.mark.parametrize('k', [{'one': 951}, {'two': 531}, {'author': 'Somebody Else'}, {'second': (DOLPHINS[0].replace('Mark Rolston', 'Mark Ralston'), ''), 'name': ('Mark Ralston',)}])
def test_and_when_it_proves_nothing(lab, k):  # the length of one fits, another author, another name
    pern(lab, **k); assert lab.run() == {}


def test_the_second_keeps_its_witness(lab):
    a, b = pern(lab, two=531); assert lab.run() == {}
    SN.SET[a] = {'t': 'All the Weyrs of Pern', 'n': ['Mark Rolston'], 'm': 950, 'x': ['B002V5CHNA'], 'o': ['Mel Foster']}; lab.md('w').update(asin='', narratorName='Mark Rolston', narrators=['Mark Rolston']); A.SOURCE_STATE[b]['aud']['runtime_sec'] = 659 * 60
    (SC.load(A)); import unittest.mock as um
    with um.patch.object(SC, 'load', lambda A_: {'seen': {}, 'stop': {}, 'later': {}}): assert lab.run()[('d', 'narrators')] == ['Mark Rolston']


def test_a_misheard_reader_stays(lab):  # three hearings of Sam Tsoutsouvas, the lengths fit; 'Zera J. Nukwe' = Zehra Jane Naqvi
    for i, (t, h, f, m) in enumerate((('Confessor', 'Sam Chuchavis', 1393, 1395), ('The Omen Machine', 'Sam Chuchavis', 899, 900), ('Severed Souls', 'Sam Chuchanis', 1091, 1090))):
        lab.book(f'g{i}', t, 'Terry Goodkind', ['Sam Tsoutsouvas'], asin=f'B00000009{i}', mins=m, file_mins=f, publisher='Brilliance Audio'); lab.say(f'g{i}', f'Brilliance Audio presents the unabridged recording of {t} by Terry Goodkind, performed by {h}. Chapter one.', '', [h], model='small')
    lab.book('z', 'The Orb of Cairado', 'Katherine Addison', ['Zehra Jane Naqvi'], asin='B0FXYPVZDY', mins=189, file_mins=189.3, publisher='Recorded Books'); lab.say('z', 'Recorded Books presents The Orb of Cairado by Katherine Addison, narrated by Zera J. Nukwe. Chapter One.', '', ['Zera J. Nukwe'], model='small')
    assert lab.run() == {}


def heard(text, names, authors=('Anne McCaffrey',), t='The Dolphins of Pern'): return SN.credits(A, {'intro': text, 'credits': '', 'heard': list(names)}, t, list(authors), [])


def test_a_heading_behind_the_name():
    assert heard(DOLPHINS[0], ['Mark Rolston']) == [['Mark Rolston']]
    say = lambda x: f'The Dolphins of Pern by Anne McCaffrey read by {x}'
    assert heard(say('Mark Rolston and Kate Reading Prologue 102 years'), ['Mark Rolston', 'Kate Reading']) == [['Mark Rolston', 'Kate Reading']]
    assert not heard(say('Mark Rolston and Kate Reading Prologue 102 years'), ['Mark Rolston'])               # the second one is not swallowed
    assert not heard(say('Mark Rolston Kate Reading Prologue 102 years'), ['Mark Rolston']) and not heard(say('Mark Rolston Prologue read by Kate Reading. Then'), ['Mark Rolston'])


def test_the_copyright_of_the_recording():
    f = SC.closing3349
    assert f(WEYRS[1]) == [('1995', 'The Publishing Mills')] and f(DOLPHINS[1]) == [('1994', 'The Publishing Mills')] and f('Production Copyright 2007, books on tape.') == [('2007', 'Books on Tape')] and f('This recording is copyrighted 2003 by W.F. Howes Ltd. In a world') == [('2003', 'W. F. Howes Ltd')]
    for t in ('Copyright 1991 by Anne McCaffrey.', 'Copyright 1991, Bantam Books.', 'Text Copyright 1991, Recorded Books.', 'Copyright 2007 by Dan Simmons. Production by Books on Tape.'): assert f(t) == [], t


def test_its_year(monkeypatch, tmp_path):
    import audio_year as AY
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); AY._HEARD2317.clear(); (tmp_path / 'spoken_narrators.json').write_text(json.dumps({'x': {'duration': 1000, 'intro': WEYRS[0], 'credits': WEYRS[1]}, 'y': {'duration': 1000, 'intro': '', 'credits': 'Copyright 1991 by Anne McCaffrey.'}}))
    y = lambda i: AY.spoken2317(A, {'id': i, 'media': {'duration': 1000, 'metadata': {}}}, '1991'); assert y('x') == '1995' and y('y') == ''


# ---- whose value is it
@pytest.mark.parametrize('src, mine', [('applied:20261105-114848', False), ('applied:book-1', True), ('manual', True), ('manual:fl7', True), ('review', True), ('book_page', True), ('asin_search', False), (None, False)])
def test_one_reading_of_the_sources(lab, src, mine):
    a, _ = pern(lab); A._JOURNAL_LAST[(a, 'isbn')] = {'source': src, 'new': '9780593022245', 'ts': '2026-11-05'}; got = lab.run(); assert (('w', 'isbn') not in got) is mine and SC.yours(A, {'source': src}) is mine


# ---- F3346
def left(lab, k, old, **lines):
    A._JOURNAL_LAST[(k, 'asin_gone3346')] = {'ts': '2026-12-24T11:24', 'old': old, 'new': ''}; A._JOURNAL_LAST.update({(k, f): v for f, v in lines.items()})


def test_white_wolf(lab):
    k = wolf(lab, isbn='9781409173298'); lab.md('ww').update(asin='', narratorName='Christopher Kay', narrators=['Christopher Kay']); SN.SET[k] = {'t': 'White Wolf', 'n': ['Christopher Kay'], 'm': 1030, 'x': ['B072R6QKHW']}; left(lab, k, 'B072R6QKHW')
    got = lab.run(); assert got[('ww', 'isbn')] == '' and got[('ww', 'publisher')] == 'W. F. Howes Ltd' and lab.run() == {}


@pytest.mark.parametrize('isbn, refuted, gone', [('9781338589016', '1338589016', True), ('9781338589030', '1338589040', False)])
def test_with_a_new_asin_only_what_is_proven(lab, isbn, refuted, gone):  # 'Catching Fire', 'Mockingjay'
    k = lab.book('c', 'Catching Fire', 'Suzanne Collins', ['Carolyn McCormick'], asin='B002V8L166', mins=700, file_mins=700, publisher='Scholastic Audio', isbn=isbn); lab.say('c', 'Scholastic Audiobooks presents Catching Fire by Suzanne Collins, read by Carolyn McCormick. Chapter 1', '', ['Carolyn McCormick'])
    SN.SET[k] = {'t': 'Catching Fire', 'n': ['Carolyn McCormick'], 'm': 700, 'x': [refuted]}; left(lab, k, refuted); assert lab.run() == ({('c', 'isbn'): ''} if gone else {}) and lab.run() == {}


@pytest.mark.parametrize('later', [False, True])
def test_what_was_written_since_stays(lab, later):
    k = wolf(lab, isbn='9781409173298'); lab.md('ww').update(asin='', narratorName='Christopher Kay', narrators=['Christopher Kay']); SN.SET[k] = {'t': 'White Wolf', 'n': ['Christopher Kay'], 'm': 1030, 'x': ['B072R6QKHW']}
    ts = '2026-12-25' if later else '2026-12-01'; left(lab, k, 'B072R6QKHW', isbn={'ts': ts, 'source': 'isbn_fill_print', 'new': '9781409173298'}, publisher={'ts': ts, 'source': 'audible_meta', 'new': 'Orion'}); assert bool(lab.run()) is not later


@pytest.mark.parametrize('case', ['', 'other run', 'later', 'yours', 'other reader', 'author'])
def test_reader_and_asin_changed_in_one_run(lab, monkeypatch, case):  # 'The Long Way to a Small, Angry Planet'
    import recording_isbns as RI
    monkeypatch.setattr(RI, 'kept', lambda A_: {'0062969536': ['9780062969538', 1]})
    monkeypatch.setattr(RI, 'owner_known', lambda *a: True)  # F3368: Open Library has answered
    k = lab.book('l', 'The Long Way to a Small, Angry Planet', 'Becky Chambers', ['Rachel Dulude'], asin='0062969536', reads=['Patricia Rodriguez'] if case == 'other reader' else None, publisher='Hodderscape', isbn='9781500453305')
    lab.book('o', 'Other', 'Some Writer', ['Some Reader']); lab.say('o', 'Other by Some Writer, read by Some Reader. Chapter one.', '', ['Some Reader'])
    A._JOURNAL_LAST[(k, 'asin_swap3346')] = {'ts': '2026-11-10T07:47', 'old': 'B00W8DCTJ2', 'new': '0062969536', 'run': 'r1'}; A._JOURNAL_LAST[(k, 'narr_run3346')] = {'run': 'r2' if case == 'other run' else 'r1', 'old': ['Becky Chambers' if case == 'author' else 'Patricia Rodriguez']}
    if case in ('later', 'yours'): A._JOURNAL_LAST.update({(k, f): {'ts': '2026-11-11' if case == 'later' else '2026-11-01', 'source': 'book_page' if case == 'yours' else 'audible_meta'} for f in ('publisher', 'isbn')})
    assert lab.run() == ({} if case else {('l', 'publisher'): '', ('l', 'isbn'): '9780062969538'})


def test_the_lines_of_the_journal(monkeypatch, tmp_path):
    p = tmp_path / 'changes.jsonl'; l = lambda i, f, old, new, src, run='r1': json.dumps({'ts': '2026-11-10T07:47', 'run': run, 'item': i, 'key': 'l_' + i, 'title': 'T', 'field': f, 'old': old, 'new': new, 'source': src})
    p.write_text('\n'.join([l('a', 'asin', 'B1', 'B2', 'applied:manual-1'), l('a', 'narrators', ['Ann Bee'], ['Cee Dee'], 'applied:manual-1'), l('b', 'narrators', ['Ann Bee'], ['Ann Bee', 'Cee Dee'], 'audible_meta'), l('c', 'asin', 'B1', '', SC.SOURCE), l('c', 'asin', None, 'B3', 'asin_search')]) + '\n', encoding='utf-8')
    monkeypatch.setattr(A, 'CHANGES_FILE', str(p)); monkeypatch.setattr(A, '_JOURNAL_LAST', {}); g = lambda i, f: A.journal_last('l_' + i, f) or {}
    assert g('a', 'asin_swap3346')['new'] == 'B2' and g('a', 'narr_run3346') == {'run': 'r1', 'old': ['Ann Bee']} and not g('b', 'narr_run3346') and g('c', 'asin_gone3346')['old'] == 'B1' and not g('c', 'asin_swap3346')


# ---- F3347
def test_proven_houses(monkeypatch):
    monkeypatch.setattr(SC, 'MAKERS3340', set()); m = lambda t: SC.other_maker3340(A, {'intro': t, 'credits': ''}, ['Dan Simmons'], ['Orion'])
    for t in ('Books on tape presents The Terror by Dan Simmons.', 'Clipper Audio presents The Terror.', 'Tall Tales Audio presents The Terror.', 'The book was produced in 1999 by Books on Tape Incorporated.', 'Recorded by W.F. Howes.'): assert m(t), t
    for t in ('Produced by Ladbroke Audio.', 'Produced by Jen Patton Sanchez.', 'This audiobook presents The Terror.', 'The Audio presents The Terror.', 'Bantam presents The Terror.', 'Published by Books on Tape.'): assert m(t) == '', t


# ---- F3350
@pytest.mark.parametrize('case, want', [('', 'Books on Tape'), ('there', None), ('you emptied it', None), ('undone', None), ('locked', None), ('other file', None), ('two', None), ('owner', 'Recorded Books'), ('unknown', None), ('book', None)])
def test_an_empty_publisher_from_the_recording(lab, case, want):
    k = lab.book('t', 'The Terror', 'Dan Simmons', ['John Lee'], publisher='Some House' if case == 'there' else None)
    end = {'two': 'Copyright 2007, Recorded Books. Copyright 2007, books on tape.', 'owner': 'Copyright 2007, Recorded Books.', 'unknown': '', 'book': 'Copyright 2007 by Dan Simmons.'}.get(case, 'Production Copyright 2007, books on tape.'); lab.say('t', ('Tall Tales' if case in ('unknown', 'book') else 'Books on tape') + ' presents The Terror by Dan Simmons, read by John Lee. It was cold.', end, ['John Lee'])
    if case == 'you emptied it': A._JOURNAL_LAST[(k, 'publisher')] = {'source': 'manual', 'new': '', 'ts': '2026-12-08'}
    if case == 'undone': A._UNDONE_VAL[(k, 'publisher')] = {A.listing_value('publisher', 'Books on Tape')}
    if case == 'locked': lab.its['t']['media']['tags'].append('lock_publisher')
    if case == 'other file': lab.its['t']['media']['duration'] += 900
    assert lab.run() == ({('t', 'publisher'): want} if want else {}) and lab.run() == {}


# ---- F3348
def test_foreign_entries_stay_byte_for_byte(monkeypatch, tmp_path):
    (tmp_path / 's').mkdir(); monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path / 's'))
    p = tmp_path / 'overrides.json'; mine = {'asin': 'B018W612C8', 'identity': True}; other = {'l_a': {'asin': 'B00AWDA6C2', 'hardcover': 'https://hardcover.app/books/realms-of-war'}, 'l_ü': {'asin': 'B0FÜR00001', 'note': 'Käpt’n 1.50'}}
    monkeypatch.setattr(A, 'OVERRIDES_FILE', str(p)); A.rw_json(str(p), {'l_a': other['l_a']}); A.rw_json(str(p), {**other}); want = p.read_bytes(); A.rw_json(str(p), {'l_a': other['l_a'], 'l_st': mine, 'l_ü': other['l_ü']})
    monkeypatch.setattr(A, 'OVERRIDES', {**other, 'l_st': dict(mine)}); monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A, '_UNDONE_VAL', {'_ids': set()}); monkeypatch.setattr(SN, 'SET', {k: {'t': 'T', 'n': ['X Y'], 'x': [e['asin']]} for k, e in {**other, 'l_st': mine}.items()})
    monkeypatch.setattr(A, '_JOURNAL_LAST', {'_': True, ('l_st', 'asin_repair3342'): {'new': 'B018W612C8'}, ('l_st', 'asin'): {'source': SC.SOURCE, 'new': ''}, ('l_a', 'asin'): {'source': 'manual', 'run': 'other', 'new': 'B00AWDA6C2'}})
    assert SC.drop_override3348(A) == 1 and p.read_bytes() == want and sorted(x.name for x in tmp_path.iterdir()) == ['overrides.json', 's']


@pytest.mark.parametrize('case', ['', 'more', 'not refuted', 'yours since', 'changed meanwhile', 'dry'])
def test_our_override_goes_with_its_asin(monkeypatch, tmp_path, case):
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path))
    p = tmp_path / 'overrides.json'; e = {'asin': 'B018W612C8', 'identity': True, **({'goodreads': '7'} if case == 'more' else {})}; both = {'l_st': e, 'l_x': {'asin': 'B0YOURS001'}}; run = {'source': 'manual', 'run': SC.REPAIR3342, 'new': 'B018W612C8'}
    p.write_text(json.dumps({**both, **({'l_st': {'asin': 'B0NEWER001'}} if case == 'changed meanwhile' else {})})); monkeypatch.setattr(A, 'OVERRIDES_FILE', str(p)); monkeypatch.setattr(A, 'OVERRIDES', json.loads(json.dumps(both))); monkeypatch.setattr(A, 'DRY_RUN', case == 'dry'); monkeypatch.setattr(A, '_UNDONE_VAL', {'_ids': set()})
    monkeypatch.setattr(A, '_JOURNAL_LAST', {'_': True, ('l_st', 'asin_repair3342'): run, ('l_st', 'asin'): {'source': 'manual', 'run': 'later'} if case == 'yours since' else {'source': SC.SOURCE, 'new': 'B017WQALGM'}}); monkeypatch.setattr(SN, 'SET', {'l_st': {'t': 'Staked', 'n': ['Luke Daniels'], 'x': [] if case == 'not refuted' else ['B018W612C8']}})
    n = SC.drop_override3348(A); d = json.loads(p.read_text()); assert d['l_x'] == {'asin': 'B0YOURS001'}
    if case in ('', 'more'): assert n == 1 and d.get('l_st') == ({'goodreads': '7'} if case == 'more' else None) and A.OVERRIDES.get('l_st') == d.get('l_st') and SC.drop_override3348(A) == 0
    else: assert n == 0 and d['l_st'].get('asin')


def test_only_once_then_it_is_yours(monkeypatch, tmp_path):  # the book page writes the ASIN into overrides.json without a line in the journal
    p = tmp_path / 'o.json'; a = 'B018W612C8'; e = {'asin': a, 'identity': True}; monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'OVERRIDES_FILE', str(p)); monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A, '_UNDONE_VAL', {'_ids': set()}); monkeypatch.setattr(A, 'MANUAL_FIELDS', {})
    st = tmp_path / SC.STATE_FILE; st.write_text(json.dumps({'seen': {'l_q': ['m', 'same', 5]}, 'stop': {}, 'later': {}})); line = {'source': 'manual', 'run': SC.REPAIR3342, 'new': a}; monkeypatch.setattr(A, '_JOURNAL_LAST', {'_': True, ('l_s', 'asin_repair3342'): line, ('l_g', 'asin_repair3342'): line, ('l_n', 'asin_repair3342'): line, ('l_s', 'asin'): {'source': SC.SOURCE, 'new': ''}})
    monkeypatch.setattr(SN, 'SET', {k: {'t': 'T', 'n': ['X Y'], 'x': [a]} for k in ('l_s', 'l_g')}); p.write_text(json.dumps({'l_s': e})); monkeypatch.setattr(A, 'OVERRIDES', {'l_s': dict(e)})
    assert SC.drop_override3348(A) == 1 and json.loads(p.read_text()) == {} and SC.gone3348(A) == {'l_s', 'l_g'} and json.loads(st.read_text())['seen'] == {'l_q': ['m', 'same', 5]} and SC.repair3342(A, 'l_n') == a   # its entry was gone already: marked, too; not refuted: not
    for k in ('l_s', 'l_g'): p.write_text(json.dumps({k: e})); A.OVERRIDES.clear(); A.OVERRIDES[k] = dict(e); assert SC.drop_override3348(A) == 0 and json.loads(p.read_text()) == {k: e} and SC.override3342(A, k, A.OVERRIDES[k]) == e
    import main_fields as MF; assert SC.fixed(A, MF, __import__('abs_series'), 'l_g', {'id': 'g', 'media': {'metadata': {}}}, {'narrators': ['X Y'], 'narratorName': 'X Y'}, a, []) == SC.OWNER[1]


def test_the_mark_outlives_the_run(lab):
    pern(lab); p = os.path.join(A.SCRIPT_DIR, SC.STATE_FILE); A.rw_json(p, {'seen': {}, 'stop': {}, 'later': {}, 'over3348': ['l_x']}); lab.run(); d = json.load(open(p)); assert d['over3348'] == ['l_x'] and d['seen']


@pytest.mark.parametrize('a, b, same', [('Harper Audio', 'HarperAudio', True), ('Harper Audio', 'HarperCollins Publishers', False), ('Listening Library', 'Penguin Random House Audio', True), ('Books on Tape', 'Blackstone Audio, Inc.', False), ('Books on Tape', 'Little, Brown & Company', False), ('Clipper Audio', 'Orion', False),
                                        ('Hachette Audio', 'Little, Brown Audio', True), ('Audio', 'Audio', False), ('Recorded Books', 'Recorded Books, Inc.', True)])
def test_one_house_or_two(a, b, same): assert SC.same_house3340(a, b) is same


def test_a_name_written_apart_is_no_other_maker():
    e = {'intro': 'Harper Audio presents Some Book by Ann Moon, read by Simon Vance.', 'credits': ''}; assert not SC.other_maker3340(A, e, ['Ann Moon'], ['HarperAudio']) and SC.other_maker3340(A, e, ['Ann Moon'], ['Blackstone Audio, Inc.'])
