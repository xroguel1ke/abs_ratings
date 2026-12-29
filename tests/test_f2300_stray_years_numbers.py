"""F2300 - F2317 (reading of 300 books, 2026-12-26): years, stray Goodreads records, numbers of recordings and plays, subject lines, subtitles with years, double houses, the year in the closing credits. No network."""
import collections
import json
import os
import sys
import types

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import abs_ratings as A  # noqa: E402
import abs_series as S  # noqa: E402
import audio_year as AY  # noqa: E402
import ebook_meta as E  # noqa: E402
import recording_isbns as RI  # noqa: E402
import stray_records as SR  # noqa: E402
import year_imprint as YI  # noqa: E402
from test_f924_main_fields import EB, lib  # noqa: E402,F401
from test_f1105_new_ebook_complete import task  # noqa: E402,F401

GR = 'https://www.goodreads.com/book/show/'


@pytest.fixture(autouse=True)
def _own(monkeypatch, tmp_path):
    monkeypatch.setattr(E, 'A', A, raising=False); monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(E, '_AUDIO_BY750', {})
    RI._KEPT.update(path=None, d={}); RI._ASINS.update(of=None, s=set()); AY._HEARD2317.clear(); yield
    RI._KEPT.update(path=None, d={}); RI._ASINS.update(of=None, s=set())


# ---- years
def test_f2300_copyright_of_the_year_to_come():
    c = collections.Counter({2015: 3}); f = YI.agreed2300
    assert f({'c': [2016]}, 2016, 'c', {2016}, set(), set(), {2015}, c)[0] == 2015  # 'The Secret of Our Success'
    assert f({'c': [2016]}, 2016, 'c', {2016}, {2016}, set(), {2015}, c) is None  # Wikidata says the copyright's year
    assert f({'c': [2014]}, 2014, 'c', {2014}, set(), set(), {2013}, collections.Counter({2013: 2, 2014: 1})) is None  # 'Neanderthal Man'
    assert f({'c': [2016]}, 2016, 'c', {2016}, set(), set(), {2015}, collections.Counter({2015: 1})) is None


def test_f2301_first_published_before_its_own_copyright():
    f = YI.agreed2300
    assert f({'c': [2011], 'first': [2010]}, 2010, 'first', {2010}, set(), set(), {2011}, collections.Counter({2011: 4, 2010: 1}))[0] == 2011  # 'Inferno'
    assert f({'c': [2017], 'first': [2016]}, 2016, 'first', {2016}, set(), set(), {2016}, collections.Counter({2016: 9, 2017: 3})) is None  # 'The Radium Girls'


def test_f2302_year_the_new_file_does_not_name():
    e = {'y': '2018', 'bad': '2022', 'ord': 1, 'why': 'the imprint and the order of the series'}
    assert YI.gone2302({'c': [2021]}, [(e, '2018')])[0] == 2022
    assert YI.gone2302({'c': [2018]}, [(e, '2018')]) is None and YI.gone2302({}, [(e, '2018')]) is None and YI.gone2302({'c': [2021]}, [(e, '2019')]) is None
    assert YI.gone2302({'c': [2021]}, [({'y': '2022', 'back': 1, 'why': 'x'}, '2022')]) == (2022, 'x')  # stays in the next run


# ---- Goodreads
W = {'title': 'Packing for Mars', 'lang': 'English', 'hc': 'Hardcover (900):<br>4.1', 'readers': []}


def test_f2304_kinds_votes_and_readers():
    assert SR.why(GR + '1-packing-for-mars-for-kids', '', '3000', W) and SR.why(GR + '1.Thinner', '', 2, {'title': 'Thinner', 'hc': 414})
    assert not SR.why(GR + '1-packing-for-mars', '', '80000', W) and not SR.why(GR + '1-packing-for-mars', '', 9, {**W, 'hc': 19}) and not SR.why(GR + '1-packing-for-mars', '', None, W)
    assert not SR.why(GR + '1-x-graphic-novel', '', 50000, {**W, 'title': 'X: The Graphic Novel'})  # our book is one
    beck = GR + '9-harry-potter-und-der-feuerkelch-gesprochen-von-rufus-beck'; m = {'title': 'Harry Potter und der Feuerkelch', 'lang': 'German'}
    assert SR.why(beck, '', 500, m) and not SR.why(beck, '', 500, {**m, 'readers': ['Rufus Beck']}) and SR.why(beck, '', 500, {**m, 'readers': ['Felix von Manteuffel']})
    half = {'title': 'Sphären der Macht', 'lang': 'German', 'hc': 3000}
    assert not SR.why(GR + '5-sph-ren-der-macht', '', 700, half) and SR.why(GR + '5-the-broken-eye', '', 700, half)  # one half of a translation
    assert not SR.why(GR + '1', '', 1, None) and SR.votes('Goodreads (1,653,805):<br>x') == 1653805


def test_f2304_a_new_find_is_refused_and_your_link_is_not():
    A.GR_CTX['work2304'], A.GR_CTX['manual'] = W, None
    assert A.gr_stray2304(GR + '7-packing-for-mars-for-kids', 'Packing for Mars for Kids', 3000)
    A.GR_CTX['manual'] = GR + '7'; assert not A.gr_stray2304(GR + '7-packing-for-mars-for-kids', 'Packing for Mars for Kids', 3000)
    A.GR_CTX['work2304'], A.GR_CTX['manual'] = None, None


def test_f2304_the_ebook_does_not_copy_it():
    row = lambda n, url, c: f'{n} ({c}):<br /><a href="{url}" target="_blank">🏆</a> ⭐⭐⭐⭐ 4.0 / 5 - Rating<br />'
    blk = lambda url, n: f"<p>text</p><br /><br />─── Ratings &amp; Infos ───<br />{row('Hardcover', 'https://hardcover.app/books/x', 900)}{row('Goodreads', url, n)}───────────────"
    em = {'title': 'Packing for Mars', 'language': 'English'}
    good, bad = blk(GR + '1-packing-for-mars', 80000), blk(GR + '2-packing-for-mars-for-kids', 3000)
    assert E.twin_goodreads772('', good, 'English', 'English', em) and not E.twin_goodreads772('', bad, 'English', 'English', em) and SR.line(A, {**em, 'description': bad}) and not SR.line(A, {**em, 'description': good})


# ---- ISBN
def ed(i, fmt=1, pub='Orbit', lang='English', **k): return {'isbn_13': i, 'reading_format_id': fmt, 'publisher': {'name': pub}, 'language': {'language': lang}, **k}


def test_f2310_the_number_of_the_cd():
    tw = {'isbn': '9781549171772', 'asin': 'B0794BXZBF'}; r = RI.why(A, E, '9781549171772', 'Little, Brown & Company', tw); assert r.startswith('strong')
    up, _ = E.isbn_pub755('9781549171772', 'Little, Brown & Company', [ed('9781549171772'), ed('9780316556330', 4)], 'English', own=[], rec=r)  # Hardcover calls the CD a print
    assert up['isbn'] == '9780316556330'
    assert E.isbn_pub755('9781549171772', 'Orbit', [ed('9781549171772')], 'English', own=[], rec=r)[0]['isbn'] == ''  # never itself again
    assert 'isbn' not in E.isbn_pub755('9781549171772', 'Orbit', None, 'English', rec=r)[0]  # Hardcover has not answered: later
    assert E.isbn_pub755('9781549171772', 'Orbit', None, 'English', rec=r, alone=True)[0]['isbn'] == ''  # nobody to ask
    assert 'isbn' not in E.isbn_pub755('9781549171772', 'Orbit', [ed('9781549171772')], 'English', own=[])[0]


def test_f2310_audible_names_the_number(monkeypatch):
    tw = {'isbn': '9781250402257', 'asin': 'B0DFRGJ7WB'}; i = tw['isbn']
    assert RI.open_question(A, E, i, tw) and not RI.why(A, E, i, 'Tor Publishing Group', tw)
    asked = []

    def get(url, params=None, **_):
        asked.append((url, params['asins'])); return types.SimpleNamespace(status_code=200, json=lambda: {'products': [{'asin': 'B0DFRGJ7WB', 'isbn': i}, {'asin': 'B000000001'}] if '.com' in url else []})
    monkeypatch.setattr(A.requests, 'get', get); monkeypatch.setattr(A, 'throttle', lambda *a: None); monkeypatch.setattr(A, 'DRY_RUN', False)
    RI.ask(A, [tw['asin'], 'B000000001', tw['asin']]); assert [u for u, _ in asked] == ['https://api.audible.com/1.0/catalog/products', 'https://api.audible.de/1.0/catalog/products'] and asked[1][1] == 'B000000001'
    RI.ask(A, [tw['asin'], 'B000000001']); assert len(asked) == 2  # both answers are kept
    r = RI.why(A, E, i, 'Tor Publishing Group', tw); assert r and not r.startswith('strong') and not RI.open_question(A, E, i, tw)
    assert 'isbn' not in E.isbn_pub755(i, 'pirateaba', [ed(i, 4, 'pirateaba')], 'English', own=[], rec=r)[0]  # Hardcover knows it as an e-book ('Blood of Liscor')
    assert E.isbn_pub755(i, 'Tor', [ed(i, 1, 'Tor'), ed('9781250324634', 4, 'Tor')], 'English', own=[], rec=r)[0]['isbn'] == '9781250324634'
    RI._KEPT.update(path=None); assert RI.answered(A, tw['asin'])  # from the file


def test_f2310_no_answer_is_no_answer(monkeypatch):
    def get(*a, **k): raise A.requests.RequestException('x')
    monkeypatch.setattr(A.requests, 'get', get); monkeypatch.setattr(A, 'throttle', lambda *a: None); RI.ask(A, ['B0DFRGJ7WB']); assert not RI.answered(A, 'B0DFRGJ7WB')


def test_f2310_the_asin_and_blackstone():
    E._AUDIO_BY750[('__folder__', 'x')] = ('L', {'media': {'metadata': {'asin': '0008350477'}}}); i = E.isbn13_755('0008350477')
    assert RI.why(A, E, i, 'HarperCollins', {}).startswith('strong')
    q = '9781504634304'; assert RI.why(A, E, q, 'Quirk Books', {}).startswith('weak') and not RI.why(A, E, q, 'Blackstone Publishing', {}) and not RI.why(A, E, q, '', {})
    r = RI.why(A, E, q, 'Quirk Books', {}); assert 'isbn' not in E.isbn_pub755(q, 'Quirk Books', [ed(q, 1, 'Quirk Books')], 'English', own=[], rec=r)[0]  # Hardcover lists it


def test_f2311_the_script_of_the_play():
    m = {'title': 'Black Coffee', 'genres': ['Mystery']}; i = '9780573618857'; r = RI.why(A, E, i, 'HarperCollins', {}, m)
    assert 'play' in r and not RI.other(i, {'title': 'Black Coffee', 'genres': ['Plays']}) and E.isbn_pub755(i, 'HarperCollins', [ed(i, 1, 'Samuel French, Inc.'), ed('9780007299515', 1, 'Harper')], 'English', own=[], rec=r)[0] == {'isbn': '9780007299515'}
    g = RI.why(A, E, '9780822204756', 'Dramatists Play Service, Inc.', {}, {'title': 'The Grapes of Wrath'})
    assert E.isbn_pub755('9780822204756', 'Dramatists Play Service, Inc.', [], 'English', own=[], rec=g)[0] == {'isbn': '', 'publisher': ''}
    assert RI.other('9780261102224', {'title': 'The Book of Lost Tales, Part II'}) and not RI.other('9780261102224', {'title': 'The Book of Lost Tales, Part I'}) and RI.other('9780786013029', {'title': 'Make Me King'})
    assert A.hc_title_tail('Black Coffee: A Mystery Play in Three Acts', 'Black Coffee') is None and A.hc_title_tail('Babel: Or the Necessity of Violence', 'Babel')


def test_f2311_a_new_audiobook_gets_no_such_number(monkeypatch):
    monkeypatch.setattr(A, 'hc_query', lambda q, v: {'editions': [ed('9780573618857'), ed('9781549171772'), ed('9780007299515')]}); monkeypatch.setattr(A.recorder, 'REPLAY_DIR', None); monkeypatch.setattr(A.recorder, 'RECORD_DIR', None)
    assert A.hc_replacement_isbn({'id': 1, 'title': 'Black Coffee'}, 'B000000000', 0)[0] == '9780007299515'


# ---- genres, description, subtitle, publisher
def test_f2312_subject_lines(monkeypatch):
    monkeypatch.setattr(E, '_AUDIO_GENRES752', {S.genre_key(x) for x in ('Historical Fiction', 'Literary Fiction', 'World War I', 'Women', 'Fantasy', 'Mystery')})
    assert E.ebook_genres752(['Fiction', 'Historical', 'World War I', 'Literary', 'Women']) == ['Historical Fiction', 'World War I', 'Literary Fiction', 'Women']
    assert E.ebook_genres752(['Fiction', 'Historical', 'Literary', 'Fantasy']) == ['Fantasy'] and E.joined2312(['Historical', 'Women']) == ['Historical', 'Women']


def test_f2313_a_line_about_the_series_is_a_stub():
    assert A.description_stub('"The third and final entry in the series"--Jacket.') and A.description_stub('The fifth book in the Dragon Heart saga.')
    assert not A.description_stub('The third and final entry in the series sees Stephen lose his mind.')


def test_f2314_years_in_the_subtitle():
    s = [{'name': 'America in the King Years'}]
    assert not E.sub_series761('America in the King Years 1963-65', s) and E.sub_series761('America in the King Years, Book 2', s)


def test_f2315_f2316_publishers():
    assert S.house980('Aethon Audio, Soundbooth Theater', True) == 'Aethon Audio' and S.house980('Seven Seas Entertainment, Seven Seas Siren', True) == 'Seven Seas Entertainment' and S.house980('Soundbooth Theater', True) == 'Soundbooth Theater'
    assert S.house980('Aethon Books, LLC / Blackstone Publishing') == 'Aethon Books' and S.house980('Random House Audio, Deutschland', True) == 'Random House Audio, Deutschland'
    f = E.foreign_pub824
    assert f('Science Fiction Book Club', '9780575082533') and f('Jet City Comics', '9798986406725') and not f('Jet City Comics', '9781477809112') and not f('Jet City', None) and not f('Gollancz', '9780575082533')
    assert f('National Geographic Books', '9780345519054') and f('National Geographic Books', None)  # F824 as before


# ---- the year in the credits
def test_f2317_the_year_the_reader_names(tmp_path):
    say = lambda **k: open(tmp_path / 'spoken_narrators.json', 'w').write(json.dumps({'a': {'duration': 16866, **k}}))
    it = {'id': 'a', 'media': {'duration': 16866, 'metadata': {'title': 'Orphans of the Sky', 'narratorName': 'Eric Michael Summerer'}}}
    say(credits='copyright 1969 by Robert A. Heinlein, audio recording copyright 2009 by Audible, Inc.'); assert AY.proof(A, it, {}, '1963') == ('2009', 'spoken', '', '')
    AY._HEARD2317.clear(); assert AY.spoken2317(A, {**it, 'media': {'duration': 15000}}, '1963') == ''  # another recording was heard
    for t, y in (('Copyright Dove Audio Incorporated 1992', '1992'), ('Text copyright 2009 by X.', ''), ('Music Master Production Copyright 2007, Lucasfilm', ''), ('Production Copyright 2020-6 by Macmillan Audio', ''),
                 ('Production copyright 1950 by Y Audio.', ''), ('Production copyright 2001. Recording copyright 2004.', '')):
        AY._HEARD2317.clear(); say(credits=t); assert AY.spoken2317(A, it, '1963') == y, t
    AY._HEARD2317.clear(); say(credits='Production copyright 2009'); rec = {'asin': 'B1', 'release': '2012-01-01', 'runtime_sec': 16866, 'narrators_raw': ['Eric Michael Summerer']}
    assert AY.proof(A, {**it, 'media': {'duration': 16866, 'metadata': {**it['media']['metadata'], 'asin': 'B1'}}}, rec, '1963')[:2] == ('2009', 'spoken')  # F3358: two years older or more is the recording's, else Audible's date


# ---- review
def test_f2304_a_set_by_another_word_and_the_novels_of_a_comics_house():
    box = GR + '3-the-ember-war-saga-boxed-set'
    assert not SR.why(box, '', 900, {'title': 'The Ember War Saga: Books 1-3', 'hc': 5}) and not SR.why(box, '', 900, {'title': 'The Ember War', 'sub': 'The Complete Series', 'hc': 5})
    assert SR.why(box, '', 900, {'title': 'The Ember War', 'sub': 'Book 1 of The Ember War Saga', 'hc': 5}) and SR.why(box, '', 40, {'title': 'The Ember War Saga: Books 1-3', 'hc': 50})  # one volume; the votes still count
    assert not SR.why(GR + '4-the-court-of-owls-dc-comics-novels---batman', '', 900, {'title': 'The Court of Owls'}) and SR.why(GR + '4-the-court-of-owls-dc-comics', '', 900, {'title': 'The Court of Owls'})


def test_f2310_the_requests_of_the_day_are_kept_for_new_books(task, monkeypatch):  # noqa: F811
    n = task.add(EB, 'cd', 'Circe', ['Madeline Miller'], []); task.md(n)['isbn'] = '9781549171772'; task.known('cd'); asked = []
    monkeypatch.setattr(E, 'isbn_pub_step755', lambda lid, it, *a, **k: asked.append(it['id']) or True); monkeypatch.setattr(A, 'HARDCOVER_ENABLED', True); used = [True]
    monkeypatch.setattr(A, 'hc_backlog_used', lambda: used[0]); monkeypatch.setattr(A, 'hc_prefetch', lambda *a, **k: None); monkeypatch.setattr(A, 'hc_query', lambda *a, **k: None)
    task.go(new_only=False); assert asked == [] and not (A.rw_json(task.sf, track=False) or {})['cd'].get('ia')  # not looked at, not noted as looked at
    used[0] = False; task.go(new_only=False); assert asked == ['cd']


def test_f2318_one_reader_under_two_names():
    assert A.narr_keys(['Nadia May']) & A.narr_keys(['Wanda McCaddon']) and A.narr_keys(['Donada Peters']) <= A.narr_keys(['Nadia May', 'John Lee']) and A.narr_same691('Nadia May', ['Wanda McCaddon'])
    assert A.narr_keys(['Grover Gardner & Kate Reading']) >= A.narr_keys(['Tom Parker', 'Jennifer Mendenhall']) and not A.narr_keys(['Nadia May']) & A.narr_keys(['Grover Gardner'])
    assert not A.narr_same691('Nadia May', ['John Lee']) and A.narrator_canonical('Nadia May') == 'Nadia May'  # compared, never renamed


def test_f2318_the_search_takes_the_recording_and_keeps_the_name(monkeypatch):
    up = {}; monkeypatch.setattr(A, 'tag_origin691', lambda *a: True); monkeypatch.setattr(A, 'abs_update', lambda iid, key, t, u, *a, **k: up.update(u) or True)
    m = {'title': 'The Guns of August', 'authors': [{'name': 'Barbara W. Tuchman'}], 'narrators': ['Nadia May'], 'publishedYear': '1962', 'language': 'English'}
    aud = {'title_raw': 'The Guns of August', 'authors_raw': ['Barbara W. Tuchman'], 'narrators_raw': ['Wanda McCaddon'], 'meta_raw': {'language': 'english'}}
    A.online_over_tags691('i', 'L_i', m['title'], m, set(), aud, True, {}); assert 'narrators' not in up


def test_f2319_a_life_audible_names_only_as_a_root(monkeypatch):
    monkeypatch.setattr(A, '_LIB_NF756', {'N': True, 'F': False, '_loaded': True}); v = [['Memoir', 8]]
    assert A.life2319('N_1', v) and A.life2319('N_1', [['History', 2], ['Biography', 2]]) and not A.life2319('F_1', v)
    assert not A.life2319('N_1', [['Science', 7], ['Memoir', 1]]) and not A.life2319('N_1', [['History', 9], ['Biography', 2]]) and not A.life2319('N_1', None)  # 'Entangled Life'
    x = S.XL688_PREFIX; d = {x + 'N_1': ['biographiesmemoirs', 'classics'], 'N_1': ['biographiesmemoirs'], x + 'N_2': ['biographiesmemoirs'], 'N_2': ['biographiesmemoirs']}
    l = {'N_1': [['History', 'Military', 'World War II']], 'N_2': [['Science & Engineering', 'Science']]}
    monkeypatch.setattr(A, 'GENRE_SERIES_DROPS', d); monkeypatch.setattr(A, 'GENRE_LADDERS', l); monkeypatch.setattr(A, 'HC_CACHE', {'N_1': {'gva': v}, 'N_2': {'gva': [['Science', 7]]}})
    for _ in range(2): A.life_marks2319()
    assert d == {x + 'N_1': ['classics'], x + 'N_2': ['biographiesmemoirs'], 'N_2': ['biographiesmemoirs']} and l['N_1'][1:] == [['Biographies & Memoirs']] and len(l['N_2']) == 1
    assert 'Biographies & Memoirs' in S.rebuild_genres(['History', 'World War II'], l['N_1'], 6, set())
