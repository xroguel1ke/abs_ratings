"""F2950, F2951: a new rule of the e-book text check reaches the books judged before it, from the kept digest, no file is read."""
import io, os, sys
import pytest
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import abs_ratings as A, ebook_content as C
from test_f1000_ebook_content import NOW, _leftover, book, epub, w  # noqa: F401 (w: fixture)

RIGHT, OURS = 'Down Among the Salt Men', 'Down Among the Saltman'


def _d(**kw): return C.read(epub(RIGHT, 'Ada Quill', front=['Copyright © Ada Quill, 1993. All rights reserved.'], opf=RIGHT + ' (Hill Kingdom Novels)', **kw))


def _put(W, i, **e): s = W.json(C.FILE); s['books'][f'L_{i}'].update(e); [s['books'][f'L_{i}'].pop(x, None) for x, v in e.items() if v is None]; A.rw_json(str(W.tmp / C.FILE), s)


@pytest.mark.parametrize('v', ['unclear', 'right'])
def test_f2950_a_book_judged_before_the_rule(w, v):
    w.go(); w.its['new']['media']['metadata'].update(title=OURS, description=''); _put(w, 'new', v=v, why='too little evidence', tv=None, m='0123456789:3.8', dg=C.pack(_d()))
    w.go(); e = w.json(C.FILE)['books']['L_new']; assert e['tt'] == RIGHT and e['m'].endswith(f':{C.VERSION}.{C.JUDGE}') and not w.read()
    assert w.its['new']['media']['metadata']['title'] == RIGHT   # the final check of the same run has written it
    w.go(); e = w.json(C.FILE)['books']['L_new']; assert e['v'] == 'right' and 'tt' not in e and not w.read()
    w.go(); s = w.json(C.FILE); w.go(); assert w.json(C.FILE) == s and not w.read() and w.its['new']['media']['metadata']['title'] == RIGHT   # quiet


def test_f2950_the_digest_is_not_thrown_away_unasked(w):
    w.go(); w.its['new']['media']['metadata'].update(title=OURS, description=''); w.its['new'].update(addedAt=NOW - 20 * 86400000, mtimeMs=NOW - 20 * 86400000)
    c = w.json(C.FILE)['books']['L_new']; _put(w, 'new', v='unclear', why='x', tv=None, m='0123456789:3.8', dg=C.pack(_d()), s=[1000, w.its['new']['mtimeMs']])
    w.go(); assert w.json(C.FILE)['books']['L_new']['tt'] == RIGHT and not w.read(); w.go(); assert 'dg' not in w.json(C.FILE)['books']['L_new'] and c


def test_f2950_an_old_book_goes_through_the_brake(w):
    """The rules of today call the kept digest of an old book wrong: the file is read, and what it proves is a find of the stock (limit, summary), not an order of its own."""
    w.mp.setattr(A, 'REPORT_DIR', str(w.tmp / 'reports')); w.go(); w.its['bad'].update(addedAt=NOW - 9 * 86400000, mtimeMs=NOW - 9 * 86400000); _put(w, 'bad', v='unclear', why='x', tv=None, m='0123456789:3.8', dg=C.pack(C.read(io.BytesIO(w.abs.files["bad"]))), s=[1000, w.its['bad']['mtimeMs']])
    s = w.json(C.FILE); s['finds'] = []; A.rw_json(str(w.tmp / C.FILE), s); w.go(); s = w.json(C.FILE); assert w.read() == ['bad'] and s['books']['L_bad']['v'] == 'wrong' and [x['k'] for x in s['finds']] == ['L_bad'] and 'ORDERED' in next(w.tmp.rglob(C.FINDINGS)).read_text(encoding='utf-8')


def test_f2951_our_own_misprint_is_no_witness_for_itself():
    ours = book('d', OURS); lib = lambda *more: C.Library([ours, *(book(f'x{i}', 'The Orchard', au, d=f'A story like Saltman Wonderland.') for i, au in enumerate(more))])
    assert C.file_title2890(_d(), ours, lib('Bo Lion')) == RIGHT and C.file_title2890(_d(), ours, lib('Bo Lion', 'Nell Farrow')) == '' and lib('Ada Quill', 'Bo Lion').writers2951('saltman', ['Ada Quill']) == 1


def test_f2950_a_file_that_never_comes_is_tried_three_times(w):
    w.go(); w.its['bad'].update(addedAt=NOW - 9 * 86400000, mtimeMs=NOW - 9 * 86400000); _put(w, 'bad', v='right', why=None, m='0123456789:3.8', dg=C.pack(C.read(io.BytesIO(w.abs.files['bad']))), s=[1000, w.its['bad']['mtimeMs']])
    w.abs.status = 500; n = 0
    for _ in range(5): _put(w, 'bad', w=0); w.go(); n += 'bad' in w.read()
    e = w.json(C.FILE)['books']['L_bad']; assert n == 3 and e['v'] == 'right' and e['m'].endswith(f':{C.VERSION}.{C.JUDGE}') and not w.json(C.FILE).get('finds')


@pytest.mark.parametrize('a, b', [('The Boy in Striped Pajamas', 'The Boy in Striped Pyjamas'), ('The Sceptical Orchard', 'The Skeptical Orchard'), ('A Cosy Hill Murder', 'A Cozy Hill Murder'), ('Ploughing Saltmarsh', 'Plowing Saltmarsh')])
def test_f2952_a_british_spelling_is_no_misprint(a, b): assert not C.misprint2890(a, b) and not C.misprint2890(b, a)
