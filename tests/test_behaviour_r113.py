"""F616: a book-only longer series name gives way to Audible's name = series folder = the siblings' series (Unsouled / Unwind)."""
import os, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
import abs_ratings as A


def _facts(monkeypatch, n_short=2, n_long=1):
    f = {('l', 'unwind'): {'n': n_short, 'authors': {'neal shusterman'}, 'folders': {'unwind'}, 'name': 'Unwind', 'langs': {'English': n_short}},
         ('l', 'unwind dystology'): {'n': n_long, 'authors': {'neal shusterman'}, 'folders': {'unwind'}, 'name': 'Unwind Dystology', 'langs': {'English': n_long}}}
    monkeypatch.setattr(A, 'SERIES_FACTS', f)


def _run(path='Neal Shusterman/Unwind/03 - Unsouled {Luke Daniels}'):
    return A.series_cleanup('l', {'relPath': path}, [{'name': 'Unwind Dystology', 'sequence': '3'}], [{'name': 'Unwind', 'sequence': '3'}],
                            ['Neal Shusterman'], frozenset(), True, 'English')


def test_siblings_series_replaces_book_only_longer_name(monkeypatch):
    _facts(monkeypatch)
    out, notes = _run()
    assert [(x['name'], x['sequence']) for x in out] == [('Unwind', '3')], (out, notes)


def test_longer_name_with_own_books_stays(monkeypatch):
    _facts(monkeypatch, n_long=3)  # 'Tales of Witness' style: the longer name is a real series of the library
    out, _ = _run()
    assert [x['name'] for x in out] == ['Unwind Dystology']


def test_not_the_folder_stays(monkeypatch):
    _facts(monkeypatch)
    out, _ = _run('Neal Shusterman/Other/03 - Unsouled {Luke Daniels}')
    assert [x['name'] for x in out] == ['Unwind Dystology']
