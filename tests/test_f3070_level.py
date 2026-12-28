"""F3070 - F3074: what the level check of 2026-12-28 left as provable faults. All books here are made up."""
import json, os, re, sys, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ.setdefault('CONFIG_DIR', '/tmp/f3070')
import pytest
import abs_ratings as A, ebook_meta as E, graphic_audio as G, main_fields as MF, recording_isbns as RI


def book(i, title, pub='', author='Ada Quill', series='', isbn='', **k):
    return {'id': i, 'media': {'tags': k.pop('tags', []), 'metadata': {'title': title, 'authorName': author, 'authors': [{'name': author}], 'publisher': pub, 'seriesName': series, 'isbn': isbn, 'language': 'English', **k}}}


@pytest.fixture
def lib(monkeypatch, tmp_path):
    books, said, wrote = [], {}, []
    monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'EBOOK_LIBRARY_IDS', ['e']); monkeypatch.setattr(A, 'MANUAL_FIELDS', {}); monkeypatch.setattr(A, 'CHANGES_FILE', str(tmp_path / 'c.jsonl'))
    monkeypatch.setattr(E, 'lib_series_names732', lambda l: set()); monkeypatch.setattr(E, 'full', lambda i: next(b for b in books if b['id'] == i)); monkeypatch.setattr(RI, 'numbers', lambda *a: NUM); NUM = {}
    monkeypatch.setattr(RI, '_OWN', {'path': None, 'd': {}}); monkeypatch.setattr(RI, '_PAGES', {'own': {}, 'read': {}, 'kinds': {}, 'np': {}}); monkeypatch.setattr(A, 'undone_before', lambda *a: False); monkeypatch.setattr(A, '_UNDONE_VAL', {})
    monkeypatch.setattr(A, 'abs_update', lambda iid, k, t, up, m, src, **kw: wrote.append((iid, src, up)) or True)
    def run(np, **kw):
        books[:] = [*kw.pop('rest', [book(f'r{n}', f'Rest {n}', 'Del Rey', author=f'Other {n}') for n in range(3)]), book('x', 'Glass Harbour', kw.pop('pub', 'Random House Publishing Group'), **kw)]; wrote.clear(); st = {}
        json.dump({'books': {'e_x': {'v': 'right', 'np': np}}}, open(tmp_path / 'ebook_content.json', 'w')); MF.imprint3070(A, E, [('e', b) for b in books], False, st); return [u['publisher'] for _, s, u in wrote if s == 'imprint3070']
    run.num, run.books, run.wrote, run.dir = NUM, books, wrote, tmp_path; return run


def test_the_page_names_the_house(lib):
    assert lib([['u', 'Del Rey']]) == ['Del Rey'] and lib([['p', 'The Random House Publishing Group'], ['u', 'Del Rey Books']]) == ['Del Rey']
    assert lib([['u', 'Del Rey']], pub='Penguin Random House') == ['Del Rey'] and lib([['u', 'Del Rey']], pub='Penguin Group (USA)') == ['Del Rey']


@pytest.mark.parametrize('np, pub', [([], 'Random House Publishing Group'), ([['u', 'Del Rey']], 'Ballantine Books'), ([['u', 'Del Rey']], 'Hachette UK'), ([['p', 'Berkley']], 'Penguin Publishing Group'), ([['p', 'New American Library']], 'Penguin Group (USA)'),
                                     ([['o', 'Del Rey']], 'Random House Publishing Group'), ([['k', 'Del Rey']], 'Random House Publishing Group'), ([['c', 'Del Rey']], 'Random House Publishing Group'), ([['p', 'Tom Doherty Associates']], 'Tor Publishing Group'), ([['u', 'Bantam Books']], 'Random House Publishing Group'),
                                     ([['p', 'Random House']], 'Random House Publishing Group'), ([['u', 'Fantasy Unlimited']], 'Fantasy Unlimited Publishing Group')])
def test_no_proof(lib, np, pub): assert lib(np, pub=pub) == []   # Bantam: fewer than three books here have it


def test_another_house_speaks_against_it(lib):
    three = [book(f'r{n}', f'Rest {n}', 'Del Rey', author=f'Other {n}') for n in range(3)]
    assert [lib([[q, 'Del Rey']], series='Harbour #2', rest=[*three, book('v', 'Salt Harbour', 'Ballantine Books', series='Harbour #1')]) for q in 'fu'] == [[], ['Del Rey']]   # F3293: only 'first published by' needs the row
    assert lib([['u', 'Del Rey']], series='Harbour #2', rest=[*three, book('v', 'Salt Harbour', 'Random House Publishing Group', series='Harbour #1')]) == ['Del Rey']
    n = '9780593135204'; lib.num[n] = [(1, {'title': 'Glass Harbour', 'publisher': {'name': 'Ballantine Books'}})]
    assert lib([['u', 'Del Rey']], isbn=n) == []
    lib.num[n] = [(1, {'title': 'Glass Harbour', 'publisher': {'name': 'Random House Publishing Group'}})]; assert lib([['u', 'Del Rey']], isbn=n) == ['Del Rey']
    lib.num[n] = [(1, {'title': 'Glass Harbour', 'publisher': {'name': 'Gollancz'}})]; assert lib([['u', 'Del Rey']], isbn=n) == ['Del Rey']   # the British edition's house says nothing about the American one


def test_two_sources_need_the_page(lib):
    n = '9780593135204'; hc = lambda h: lib.num.update({n: [(1, {'title': 'Glass Harbour', 'publisher': {'name': h}})]}); ol = lambda h: (json.dump({n: ['Glass Harbour', ['Ada Quill'], int(time.time()), h]}, open(lib.dir / RI.OWNERS, 'w')), RI._OWN.update(path=None, d={}))
    three = lambda: [*(book(f'r{x}', f'Rest {x}', 'Del Rey', author=f'Other {x}') for x in range(3)), book('v', 'Salt Harbour', 'Ballantine Books', series='Harbour #1')]; row = dict(isbn=n, series='Harbour #2')
    hc('Del Rey'); ol('Del Rey Books'); assert lib([], isbn=n) == [] and lib([['u', 'Bantam Books']], isbn=n) == [] and lib([], isbn=n, pub='Random House Group (Canada)') == []
    assert lib([['u', 'Del Rey']], rest=three(), **row) == ['Del Rey']   # all three
    ol(''); assert lib([['f', 'Del Rey']], rest=three(), **row) == []
    ol('Ballantine Books'); assert lib([['u', 'Del Rey']], isbn=n) == []


def test_yours_stays(lib, monkeypatch):
    assert lib([['u', 'Del Rey']], tags=['lock_publisher']) == [] and lib([['u', 'Del Rey']], tags=['lock_all']) == []
    monkeypatch.setattr(A, 'MANUAL_FIELDS', {'e_x': {'publisher': 1}}); assert lib([['u', 'Del Rey']]) == []


N1, N2 = '9780316442657', '9781955252096'


def own(run, **cards): json.dump({n: [t, ['Ada Quill'], int(time.time()), ''] for n, t in cards.items()}, open(run.dir / RI.OWNERS, 'w')); RI._OWN.update(path=None, d={})


def says(title, card, run, isbn=N1, **m):
    own(run, **{isbn: card}); return RI.another3071(A, E, isbn, {'title': title, **m})


def test_the_comic_of_the_same_name(lib):
    assert says('Salt and Fox, Vol. 14', 'Salt and Fox, Vol. 14 (manga)', lib) and says('Salt and Fox, Vol. 12', 'Salt and Fox, Vol. 12 - manga', lib) and says('Der Fuchs', 'Der Fuchs. Comic.', lib) and says('Glass Harbour', 'Glass Harbour: The Graphic Novel', lib)
    assert not says('Salt and Fox, Vol. 14', 'Salt and Fox, Vol. 14 (light novel)', lib) and not says('Comic Timing', 'Comic Timing', lib) and not says('Fox', 'The Comic Book Killer of Fox', lib)
    assert not says('Demon Glass', 'Demon Glass Graphic Novel', lib, subtitle='A Harbour Graphic Novel') and not says('Demon Glass', 'Demon Glass (manga)', lib, genres=['Manga'])


def test_another_volume(lib):
    assert says('Mother of Glass Arc 2', 'Mother of Glass: ARC 1', lib) and says('The Mistress of Fog, Part 1', 'The Mistress of Fog, Part 2', lib)
    assert not says('Mother of Glass Arc 2', 'Mother of Glass: ARC 2', lib) and not says('The Fall of Tarn', 'Fall of Tarn: (Echoes of the Lost Book 1)', lib) and not says('Mother of Glass Arc 2', 'Mother of Glass', lib) and not says('Mother of Glass', 'Mother of Glass 1', lib)
    lib.num[N1] = [(1, {'title': 'Mother of Glass, Arc 2'})]; assert not says('Mother of Glass Arc 2', 'Mother of Glass: ARC 1', lib)   # Hardcover has it on our volume: two cards against each other
    lib.num[N1] = [(1, {'title': 'Mother of Glass: ARC 1'})]; assert says('Mother of Glass Arc 2', 'Mother of Glass: ARC 1', lib)


def test_the_number_goes_on_both_sides(lib, monkeypatch):
    own(lib, **{N1: 'Salt and Fox, Vol. 14 (manga)'}); m = {'title': 'Salt and Fox, Vol. 14', 'authorName': 'Ada Quill'}
    assert RI.why(A, E, N1, 'Yen On', {}, m).startswith('strong') and 'comic' in RI.edition(A, N1, m)
    lib.books[:] = [book('a', 'Salt and Fox, Vol. 14', isbn=N1), book('b', 'Salt and Fox, Vol. 14', isbn=N1, tags=['lock_isbn'])]; lib.wrote.clear(); monkeypatch.setattr(RI, 'ask_owners', lambda *a, **k: True)
    RI.audio_strangers(A, E, [('a', b) for b in lib.books], False, {}); assert lib.wrote == [('a', 'isbn_owner2634', {'isbn': ''})]
    own(lib, **{N2: 'Literature Guide: Glass Harbour'}); assert 'study guide' in RI.edition(A, N2, {'title': 'Glass Harbour'})


def test_it_does_not_come_back(lib, monkeypatch):
    own(lib, **{N1: 'Salt and Fox, Vol. 14 (manga)'}); e = lambda i: {'isbn_13': i, 'reading_format_id': 1, 'language': {'language': 'English'}}
    monkeypatch.setattr(A, 'hc_query', lambda q, v=None: {'editions': [e(N1), e('9780316339599')]}); assert A.hc_replacement_isbn({'id': 1, 'title': 'Salt and Fox, Vol. 14'}, '', 0)[0] == '9780316339599'
    monkeypatch.setattr(A, 'hc_query', lambda q, v=None: {'editions': [e(N1)]}); assert A.hc_replacement_isbn({'id': 1, 'title': 'Salt and Fox, Vol. 14'}, '', 0) is None


def test_it_does_not_come_back_under_a_longer_title(lib, monkeypatch):
    own(lib, **{N1: 'Tarn-Six, Vol. 3'}); e = {'isbn_13': N1, 'reading_format_id': 1, 'language': {'language': 'English'}}; monkeypatch.setattr(A, 'hc_query', lambda q, v=None: {'editions': [e]})
    hc = {'id': 1, 'title': 'Tarn-Six (Light Novel), Vol. 8: Smoke on the Water'}; assert A.hc_replacement_isbn(hc, '', 0)[0] == N1 and A.hc_replacement_isbn(hc, '', 0, own={'title': 'Tarn-Six, Vol. 8'}) is None
    assert A.hc_replacement_isbn(hc, '', 0, own={'title': 'Tarn-Six, Vol. 3'})[0] == N1


def test_real_sentences_stay():
    t = 'Mira Vance mends clocks in a town that has forgotten the hour. ' * 4
    for s in (t + 'Everything changes when nine strangers watch a video.', t + 'He dares her to watch a video!', '<p>' + t + 'Their only clue: watch a video</p>', t + 'He dares her to Watch a Video', 'view our feature on Mira, she said. ' + t): assert A.marks940(s).strip() == s.strip()
    assert not A.marks940(t + '<br>Watch a Video').endswith('Video') and 'Video' not in A.marks940('<p>' + t + '</p><p>Watch a Video</p>')


def test_captions_of_a_shop():
    t = '<p>' + 'Mira Vance mends clocks in a town that has forgotten the hour. ' * 4 + 'She will need their help...'
    assert A.desc_tidy940(t + ' Watch a Video</p>') == A.desc_tidy940(t + '</p>') and not A.desc_tidy940(t[3:] + ' Watch a Video').endswith('Video')
    x = '<b>View our feature on Ada Quill’s <i>Glass Harbour</i>.</b> <b> All-new action </b> When Mira ' + t[3:]; assert A.desc_tidy940(x).startswith('<b> All-new action') and A.desc_tidy940(A.desc_tidy940(x)) == A.desc_tidy940(x)
    s = 'They watch a video of the harbour. ' + t[3:]; assert A.desc_tidy940(s) == s
    s = t[3:] + ' In the end they only watch a video.'; assert 'only' in A.desc_tidy940(s)


def test_language_of_a_drama(monkeypatch):
    b = {'tags': {}, 'title': 'Glass Harbour', 'was': ()}; c = lambda cur, new, last={}: G.changes(A, b, {'language': cur}, set(), {'language': new}, last)
    assert c('english', 'English') == {'language': 'English'} and c('english', 'English', {'language': 'english'}) == {'language': 'English'} and c('English', 'English') == {} and c('German', 'English') == {'language': 'English'}
    assert G.changes(A, b, {'language': 'english'}, {'lock_language'}, {'language': 'English'}, {}) == {}


def test_the_subtitle_names_the_genre():
    rest = lambda g, n=3: [('e', book(f'r{i}', f'Rest {i}', genres=g)) for i in range(n)]; m = lambda s: {'title': 'Spectral Harbour', 'authorName': 'Ada Quill', 'subtitle': s}; f = E.subtitle_genres3074; s = 'A Dark Fantasy LitRPG Light Novel'
    assert f(m(s), rest(['Fantasy'])) == ['Fantasy', 'Dark Fantasy', 'LitRPG'] and f(m('A Space Opera Adventure'), rest(['Science Fiction'])) == ['Science Fiction', 'Space Opera']
    assert f(m(s), rest(['Fantasy'], 2)) == [] and f(m(s), rest(['Fantasy']) + [('e', book('q', 'Odd One', genres=['Science Fiction']))]) == [] and f(m(s)) == []
    for x in ('A LitRPG Adventure', 'A Fantasy Science Fiction Novel', 'Fantasy', None, 'The Making of a Fantasy Novel', 'A History of the Fantasy Novel in England'): assert f(m(x), rest(['Fantasy'])) == [], x
