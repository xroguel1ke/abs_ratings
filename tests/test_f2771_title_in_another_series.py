"""F2771: a kept series list of Audible that has the TITLE of our book gives it a number only when the author agrees ('Ascension' stands in eight series here: #5 of 'Book of the Dead', #8 of 'The Godling Chronicles')."""
import time
import abs_ratings as A, ebook_meta as E, missing_series as MS
from test_f1500_two_countings import lib, members  # noqa: F401  its library

NEW = lambda: time.time() * 1000
S = 'Book of Hills'; US, HIM = 'Ada Vale', 'Bo Card'


def by(d, a):  # a kept list with its authors
    for e in d.values():
        for m in e['members']: m['author'] = a
    return d


def test_whose_volume_it_is():
    o = lambda a, *us: MS.ours({'author': a} if a is not None else {}, us or (US,), A.match_author)
    assert o(US) and o('A. Vale, Ada Vale') and o(None) and not o(HIM) and not o('') and not MS.ours({'author': 'Various'}, ['Various'], A.match_author) and not MS.ours({'author': HIM}, [], A.match_author)
    assert o('C Forester', 'C. S. Forester') and o('Kenneth Graham', 'Kenneth Grahame') and o('理不尽な孫の手', 'Rifujin na Magonote') and o('Rifujin na Magonote', '理不尽な孫の手') and not o('Jack Campbell', 'Jack Vance')


def test_two_books_on_one_number(lib):
    """Both came today with #5; the list of another author's series has 'Ascension' as its volume 5: that is no word for this one."""
    two = {'a': ('L', 'Ascension', '5', {'added': NEW()}), 'b': ('L', 'The Long Descent', '5', {'added': NEW()})}
    d = lambda a: by(members([('Ascension', '5'), ('Something Else', '6')]), a)
    assert lib(two, d(HIM), series=S, author=US)() == {}
    assert lib(two, d(US), series=S, author=US)() == {'b': None}                     # his own list decides


def test_the_first_volume_of_a_series(monkeypatch):
    it = {'id': 'x', 'path': '/data/Ada Vale/Hill', 'media': {'metadata': {'title': 'Hill', 'authorName': US}}}; rows = {('Hill', '2', E.core_title('Hill Two'), '', 0, 'k2')}
    say = lambda a: (monkeypatch.setattr(A, '_members_file_cache', lambda: by(members([('Hill', '1'), ('Hill Two', '2')]), a)), E.first_number1524(f"{A.LIBRARY_IDS[0] if A.LIBRARY_IDS else 'L'}_x", it, 'Hill', rows))[1]
    monkeypatch.setattr(A, 'LIBRARY_IDS', A.LIBRARY_IDS or ['L']); assert say(US) == 'list of the volumes' and say(HIM) == ''


def test_a_witness_for_a_number(monkeypatch):
    r = {'title': 'Ascension', 'subtitle': '', 'authors': [US], 'series': [{'name': S, 'sequence': '5'}]}
    w = lambda a: (monkeypatch.setattr(A, '_members_file_cache', lambda: by(members([('Ascension', '5')]), a)), E._witness2152('L_x', r))[1]
    assert '5' in w(US) and '5' not in w(HIM)


def test_the_zero_of_a_folder(monkeypatch):
    k = 'E_x'; monkeypatch.setitem(A.HC_CACHE, k, {'id': 7, 't': 'Ascension'}); monkeypatch.setattr(E, 'answer_get855', lambda x: {'b': ['Ascension', S]}); monkeypatch.setattr(A, 'place849', lambda h: {})
    it = {'path': '/data/Ada Vale/00 - Ascension'}; z = lambda a, em: (monkeypatch.setattr(A, '_members_file_cache', lambda: by(members([('Ascension', '0')]), a)), E.zero1414(it, em, [(S, '0')], k))[1]
    for em in ({'title': 'Ascension', 'authorName': US}, {'title': 'Ascension', 'authors': [{'name': US}]}): assert z(US, em) is None and z(HIM, em) == [(S, '')]


def test_the_series_of_a_book_without_one_at_audible(monkeypatch):
    H = 'api.audible.com'; monkeypatch.setattr(A, 'SERIES_FACTS', {('L', S.lower()): {'n': 3, 'authors': {A._first_author(US)}, 'folders': set(), 'name': S, 'langs': {}}}); monkeypatch.setattr(A, 'SERIES_ASINS', {S: {'S1'}})
    from datetime import datetime, timezone
    def ask(a, asin=None):
        d = by(members([('Ascension', '4')]), a)
        for e in d.values(): e['ts'] = datetime.now(timezone.utc).isoformat()
        for n in ('_SERIES_SEQ', '_ASIN_TITLE', '_ASIN_AUTHOR2771', '_SERIES_SORT692'): monkeypatch.setattr(A, n, {})
        monkeypatch.setattr(A, '_members_file_cache', lambda: d); return A.series_by_membership('L', asin or 'BX', H, [US], 'Ascension')
    assert ask(US) == (S, '4') and ask(HIM) is None and ask(HIM, 'S10') == (S, '4')   # the very product is proof enough
