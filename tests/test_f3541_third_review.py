"""F3540 - F3543 (review of package 350e): a remembered short title comes back, the final check never swings, shops and 'A ... Novel' are labels, a set fills no gap."""
import copy, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pytest
import abs_ratings as A, ebook_meta as E, final_check as F, series_places as P
from test_f924_main_fields import AU, EB, lib as _lib
from test_f3536_full_title import ask, src
from test_f2410_series_places import row, plan
lib = _lib


@pytest.fixture(autouse=True)
def clean(monkeypatch):
    for x in (F.NO, F.FIRST, F.YOURS): x.clear()
    base = A.journal_change
    def j(iid, key, title, field, old, new, source, extra=None): F.past(A, {'key': key, 'field': field, 'old': old, 'new': new, 'source': source}); base(iid, key, title, field, old, new, source, extra)
    monkeypatch.setattr(A, 'journal_change', j)


@pytest.mark.parametrize('word', ['Epilogue', '2nd Prequel'])
@pytest.mark.parametrize('ebook', ['long', 'short'])
def test_a_pair_never_swings(lib, word, ebook):
    T = f'Mountain Man: {word}'; f = 'K B/Mountain Man/02 - ' + word; R = [('Mountain Man', '2')]
    a = lib.add(AU, 'a', T, ['K B'], R, folder=f, asin='B0a', aud={'title_raw': T, 'subtitle_raw': '', 'meta_raw': {'series': [{'name': 'Mountain Man', 'part': '2'}]}}); e = lib.add(EB, 'e', T if ebook == 'long' else word, ['K B'], R, folder=f)
    for k in (a, e): A.HC_CACHE[k] = {'id': 7, 't': word}
    A.RESULTS[a] = {'status': 'ok'}
    for n in range(4):
        lib.out.clear(); A.FINAL.run(A, E, lib.list(EB) + lib.list(AU), False, {})
        if n: assert not [x for x in lib.out if x[1] == 'title'], (n, lib.out)
    assert lib.md(a)['title'] == T


@pytest.mark.parametrize('front,ser', [('AmazonClassics', []), ('Audible Original', []), ('Hörbuch', []), ('Penguin Press', []), ('Cormoran Strike', [('A Cormoran Strike Novel', '3')]), ('Cormoran Strike', [('Cormoran Strike Novels', '3')])])
def test_shops_and_the_novels_of_a_row_are_labels(front, ser):
    t = f'{front}: Career of Evil'; assert ask('Career of Evil', ser=ser, out=[src('audible', t, ser), src('hardcover', t)])[0].get('title') is None


def test_what_belongs_to_the_title_still_comes():
    M = 'Mistborn: Secret History'; r = [('The Mistborn Saga', '3.5')]; assert ask('Secret History', ser=r, out=[src('audible', M, r), src('hardcover', M)])[0].get('title') == M


T, S = 'The Duchy of Terra', 'Shadow of Terra'
def terra(t, q, p=None, **x): return row(t, [(T, q)], **{'au': 'Glynn Stewart', 'now': [(T, q), *([(S, p)] if p else [])], 'aud': [(T, q)], **x})


@pytest.mark.parametrize('title,sub,comes', [('Shadows of the Fall', S, True), ('Shadows of the Fall', f'{S} Boxset', False), (f'{S} Trilogy', S, False), (f'{S}: Volumes I-III', S, False), ('Terra Collected', S, False), ('Terra', f'{S}: Alle drei Romane', False)])
def test_a_set_fills_no_gap(title, sub, comes):
    got = plan([terra('Relics of Eternity', '7', '1'), terra('Eyes of Tomorrow', '9', '3'), terra(title, '8', sub=sub, raw=title)])[0]; assert bool(got) is comes, got


@pytest.mark.parametrize('src_', ['ebook_moved803', 'reapply:applied:book_page', 'applied:x'])
def test_a_remembered_short_title_comes_back(lib, src_):
    k = lib.add(EB, 'c', 'Mountain Man: Epilogue', ['A B'], [('Mountain Man', '2')]); m = copy.deepcopy(lib.md(k)); assert A.abs_update('c', k, m['title'], {'title': 'Epilogue'}, m, src_) and lib.md(k)['title'] == 'Epilogue'
    k = lib.add(EB, 'd', 'Mountain Man: Epilogue', ['A B'], [('Mountain Man', '2')]); m = copy.deepcopy(lib.md(k)); assert not A.abs_update('d', k, m['title'], {'title': 'Epilogue'}, m, 'some_rule') and lib.md(k)['title'] == 'Mountain Man: Epilogue'
