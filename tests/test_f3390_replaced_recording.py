"""F3390: another recording was laid into the folder of a book ('The Three-Body Problem': Daniel York Loh, 878 min, replaced by Luke Daniels, 806 min): the length of the old file is known without 'file_min', too, and with the ASIN
of the new recording reader, publisher and ISBN of the old one leave in the same step."""
import json, os, sys
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import real_audible_3389 as REAL
import abs_ratings as A, abs_series as Q, audio_year as AY, source_state as SST, spoken_check as SC, spoken_narrators as SN

KEY, IID = 'l_tb', 'tb'
OLD, NEW = REAL.product('B0BVW67D5L'), REAL.product('B00P0277C2')  # Audible's real answers: 886 and 806 min, Head of Zeus and Macmillan Audio
DUR = 48371.0


@pytest.fixture
def w(monkeypatch):
    class W: heard, year, j = {}, {}, {}
    w = W(); w.heard, w.year, w.j = {}, {}, {}
    monkeypatch.setattr(SN, 'read', lambda A_: w.heard); monkeypatch.setattr(AY, 'store', lambda f: w.year); monkeypatch.setattr(A, 'journal_last', lambda k, f: w.j.get(f)); monkeypatch.setattr(A, 'SOURCE_STATE', {}); monkeypatch.setattr(A, 'MANUAL_FIELDS', {}); monkeypatch.setattr(A, '_UNDONE_VAL', {})
    w.m = {'title': 'The Three-Body Problem', 'authors': [{'name': 'Cixin Liu'}], 'narrators': ['Daniel York Loh'], 'publisher': 'Head of Zeus', 'isbn': '9781035909575', 'description': 'A story.'}
    w.go = lambda tags=(), old=OLD, new=NEW, dur=DUR: SC.edition_left3390(A, KEY, {'id': IID, 'media': {'metadata': w.m, 'tags': list(tags)}}, w.m, list(tags), old, new, dur)
    return w


def test_the_length_before(w):
    f = lambda d=DUR: SC.length_before3390(A, KEY, IID, d); assert f() is None                                   # nothing is known: no search
    w.year[KEY] = {'d': 52668}; assert f() == 878 and f(52668.0) is None and f(52700.0) is None                 # the same file: silent
    w.year[KEY] = {'d': 48371}; assert f() is None; w.heard[IID] = {'duration': 52667.6}; assert f() == 878      # the years were read already, the transcript is still the old file's
    A.SOURCE_STATE[KEY] = {'file_min': 806}; assert f() == 806 and f(0) == 806                                   # the last check knows it: it alone counts, a file searched for once is not searched again
    A.SOURCE_STATE[KEY] = {'file_min': None}; assert f() == 878 and f(0) is None


def test_everything_of_the_old_recording_leaves(w): assert w.go() == {'publisher': '', 'isbn': '', 'narrators': ['Luke Daniels']}


@pytest.mark.parametrize('how', ['a shared reader', 'old product fits the file', 'new product does not fit', 'no old length', 'no new reader', 'only a placeholder', 'another book', 'no file length', 'nothing old', 'nothing new'])
def test_not_certain_nothing_leaves(w, how):
    k = {'a shared reader': {'new': {**NEW, 'narrators_raw': ['Luke Daniels', 'daniel york loh']}}, 'old product fits the file': {'old': {**OLD, 'runtime_sec': DUR + 599}}, 'new product does not fit': {'new': {**NEW, 'runtime_sec': DUR + 121}}, 'no old length': {'old': {**OLD, 'runtime_sec': None}},
         'no new reader': {'new': {**NEW, 'narrators_raw': []}}, 'only a placeholder': {'new': {**NEW, 'narrators_raw': ['Full Cast']}}, 'another book': {'old': {**OLD, 'title_raw': 'Ball Lightning'}}, 'no file length': {'dur': 0}, 'nothing old': {'old': None}, 'nothing new': {'new': None}}[how]
    assert w.go(**k) == {}


def test_what_stays(w):
    assert w.go(['lock_isbn']) == {'publisher': '', 'narrators': ['Luke Daniels']} and w.go(['lock_narrators']) == {'publisher': '', 'isbn': ''} and w.go(['lock_all']) == {}
    w.j['narrators'] = {'source': 'manual', 'new': ['Daniel York Loh']}; assert 'narrators' not in w.go()                              # yours
    w.j['narrators'] = None; w.j['isbn'] = {'source': 'isbn_fill_print', 'new': '9781035909575'}; assert 'isbn' not in w.go()             # the printed book's own number
    w.j.clear(); w.m['narrators'] = ['Bruno Roubicek']; assert 'narrators' not in w.go()                                                # not the reader of the edition that goes: somebody put him there
    w.m['narrators'] = []; assert 'narrators' not in w.go()                                                                            # the ordinary step fills an empty one
    w.m['narrators'] = ['Daniel York Loh']; A._UNDONE_VAL[KEY, 'narrators'] = {A.listing_value('narrators', ['Luke Daniels'])}; assert 'narrators' not in w.go()  # you undid it


def test_the_transcript_of_this_very_file_must_not_name_somebody_else(w):
    w.heard[IID] = {'duration': DUR, 'heard': ['Bruce Wayne']}; assert 'narrators' not in w.go()
    w.heard[IID] = {'duration': DUR, 'heard': ['Luke Daniels']}; assert w.go()['narrators'] == ['Luke Daniels']
    w.heard[IID] = {'duration': 52667.6, 'heard': ['Bruno Rubecek']}; assert w.go()['narrators'] == ['Luke Daniels']                    # the old file's
    w.heard[IID] = {'duration': DUR, 'heard': []}; assert w.go()['narrators'] == ['Luke Daniels']


def test_the_old_product_without_a_publisher_is_asked_for_it(w, monkeypatch):
    asked = []; monkeypatch.setattr(A, 'USE_AUDIBLE_API', True); monkeypatch.setattr(A, 'get_audible_api', lambda a, d: asked.append(a) or REAL.product(a))
    assert w.go(old=SST.audible_facts(OLD))['publisher'] == '' and asked == ['B0BVW67D5L']  # the record as source_state.json keeps it


def test_a_role_behind_the_name(w):  # 'Robert J. Sawyer - introduction' stands so in Audible's records
    assert w.go(new={**NEW, 'narrators_raw': ['Luke Daniels', 'Ken Liu - introduction']})['narrators'] == ['Luke Daniels']  # who only reads the introduction is no reader of the book, the book step says so, too
    assert w.go(new={**NEW, 'narrators_raw': ['Luke Daniels', 'Daniel York Loh - introduction']})['narrators'] == ['Luke Daniels'] and w.go(new={**NEW, 'narrators_raw': ['Luke Daniels', 'Daniel York Loh']}) == {}
