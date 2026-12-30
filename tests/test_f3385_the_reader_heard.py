"""F3385: a reader who is heard and another one than the ASIN's, when nothing proves the product. Made-up books, the names are readers' real ones."""
import json, os, sys
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_f1280_spoken_check import lab, lib, quiet, T  # noqa: F401 (fixtures)
import real_audible_3389 as RA
import abs_ratings as A, source_state as SST, graphic_audio as GA, spoken_check as SC, spoken_narrators as SN

LOST = ['Bruno Rubecek', 'Bruno Rubiczek']
P = lambda title, readers, author='Ann Moon': {'title': title, 'authors': [{'name': author}], 'narrators': [{'name': n} for n in readers]}


@pytest.fixture
def shop(lab, monkeypatch):
    lab.shop, lab.author_asked, old = {}, [], A.requests.get
    def get(url, params=None, **k):
        if 'author' not in (params or {}) or 'title' in params: return old(url, params=params, **k)
        h = url.split('/')[2]; lab.author_asked.append((h, params['author'], params['narrator'])); a = lab.shop.get(h, [])
        if a is None: raise A.requests.RequestException('x')
        return type('R', (), {'status_code': 200, 'json': lambda s: {'products': a}})()
    monkeypatch.setattr(A.requests, 'get', get); monkeypatch.setattr(GA, '_VERDICTS', {}); monkeypatch.setattr(SN, 'MAX_ASK', 9); return lab


def two(lab, **k):
    r = quiet(lab, ['George Guidall'], ['x'], **{'file_mins': 608, **k}); lab.file['q'].update(intro=T[0].format(LOST[0]), credits=T[1].format(LOST[1]), heard=list(LOST)); return r


UK = {'api.audible.co.uk': [P('Another Tide', ['Bruno Roubicek']), P('A Third Tide', ['Bruno Roubicek']), P('Shore', ['Bruno Rubin'], 'Ben Moon')]}


def test_the_spelling_comes_from_the_authors_other_books(shop, monkeypatch):
    monkeypatch.setattr(A, 'USE_AUDIBLE_API', True); monkeypatch.setattr(A, 'get_audible_api', lambda a, d: RA.product('B0BBH3WJPH', publisher_name='Bloomsbury')); shop.shop.update(UK); k = two(shop, publisher='Bloomsbury', isbn='9781526669049')
    shop.md('q')['description'] = 'Bloomsbury presents The Quiet Harbour by Ann Moon, read by George Guidall.<br /><br />A storm comes.'; A.SOURCE_STATE[k]['aud'] = SST.audible_facts(A.SOURCE_STATE[k]['aud'])  # as it is kept: without a publisher, Audible is asked for it
    out = shop.run(); assert out[('q', 'narrators')] == ['Bruno Roubicek'] and out[('q', 'asin')] == '' and out[('q', 'publisher')] == '' and out[('q', 'isbn')] == '' and out[('q', 'description')] == 'A storm comes.'
    assert shop.author_asked == [('api.audible.com', 'Ann Moon', 'Bruno'), ('api.audible.co.uk', 'Ann Moon', 'Bruno')] and shop.run() == {} and len(shop.author_asked) == 2 and SN.SET[k]['x'] == ['B00000AAAA'] and shop.reviews() == []


@pytest.mark.parametrize('answer, left', [('Bloomsbury', ''), ('Tor', None), ('missing', None), (None, None), (RuntimeError, None)])
def test_the_house_of_the_edition_that_goes_is_asked_for(shop, monkeypatch, answer, left):
    asked = []
    def api(asin, domain):
        asked.append(asin)
        if answer is RuntimeError: raise answer('x')
        return RA.product('B0BBH3WJPH', publisher_name=answer) if answer in ('Bloomsbury', 'Tor') else answer
    monkeypatch.setattr(A, 'get_audible_api', api); shop.shop.update(UK); two(shop, publisher='Bloomsbury')
    out = shop.run(); assert out[('q', 'asin')] == '' and out.get(('q', 'publisher')) == left and asked == ['B00000AAAA']


@pytest.mark.parametrize('products', [
    [], [P('Another Tide', ['Bruno Roubicek'], 'Ben Moon')],                      # nobody; another author's reader
    [P('Another Tide', ['Bruno Roubicek']), P('Third', ['Bruno Rubicek'])],       # two people who sound like that
    [P('Another Tide', ['Bruno Ganz'])], [P('Another Tide', ['Bruna Roubicek'])]])
def test_no_proof_nothing_written(shop, products):
    shop.shop['api.audible.co.uk'] = products; two(shop); assert shop.run() == {} and shop.verdict('q') in ('review', 'unsure')


@pytest.mark.parametrize('shown, heard', [(['Sam Tsoutsouvas'], ['Sam Chuchibus', 'Sam Chuchavis']), (['George Guidall'], ['Bruno', 'Bruno']), (['George Guidall'], ['Bruno Rubecek', 'Bruno'])])
def test_a_first_name_alone_asks_and_changes_nothing(shop, shown, heard):
    shop.shop.update({'api.audible.com': [P('Another Tide', ['Sam Sutherland']), P('Third', ['Bruno Roubicek'])]}); quiet(shop, shown, ['x'], file_mins=608)
    shop.file['q'].update(intro=T[0].format(heard[0]), credits=T[1].format(heard[1]), heard=list(heard)); assert shop.run() == {} and shop.author_asked == [] and shop.md('q')['asin'] == 'B00000AAAA'


def test_no_answer_is_no_no(shop):  # nor are too many questions in one run
    shop.shop['api.audible.com'] = None; two(shop); assert shop.run() == {} and shop.verdict('q') is None
    shop.shop.update(UK); shop.shop['api.audible.com'] = []; assert shop.run()[('q', 'narrators')] == ['Bruno Roubicek']


def test_equally_long_within_two_minutes_is_not_even_asked(shop):
    shop.shop.update(UK); two(shop, file_mins=601.5); assert shop.run() == {} and shop.author_asked == []


# ------------------------------------------------------------------------------------------------ the product is proven
def verdict(lab, tmp_path, **v): (tmp_path / 'import_verdicts.json').write_text(json.dumps({'x/y': {'item_id': 'q', 'asin': 'B00000AAAA', 'kind': 'edition', 'basis': ['runtime'], 'duration': lab.its['q']['media']['duration'], **v}}))


@pytest.mark.parametrize('v, stays', [({'basis': ['chapters', 'runtime']}, True), ({'basis': ['sample']}, True), ({}, False), ({'kind': 'other_version', 'basis': ['chapters']}, False), ({'basis': ['chapters'], 'asin': 'B00000BBBB'}, False), ({'basis': ['chapters'], 'duration': 5}, False)])
def test_the_importers_verdict(shop, tmp_path, monkeypatch, v, stays):
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'REDOWNLOAD_FILE', str(tmp_path / 'r.json')); shop.shop.update(UK); two(shop); verdict(shop, tmp_path, **v)
    out = shop.run(); assert (out == {}) == stays and (not stays or shop.md('q')['asin'] == 'B00000AAAA' and shop.author_asked == [])


def test_no_order_goes_to_the_chain_and_an_old_one_leaves(shop, tmp_path, monkeypatch):  # it would load the edition of the reader who is not heard
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'REDOWNLOAD_FILE', str(tmp_path / 'r.json')); shop.shop.update(UK); k = two(shop); verdict(shop, tmp_path)
    (tmp_path / 'r.json').write_text(json.dumps({k: {'asin': 'B00000AAAA', 'kind': 'incomplete'}, 'other': {'asin': 'B00000AAAA', 'kind': 'incomplete'}})); shop.run()
    assert list(json.loads((tmp_path / 'r.json').read_text())) == ['other'] and shop.reviews() == [] and SC.told3385(A)[k]['reason'].endswith('by its length only')
    shop.md('q')['asin'] = 'B00000AAAA'; SC.back3385(A, [(k.split('_')[0], shop.its['q'], shop.md('q'))]); assert SC.told3385(A) == {}


@pytest.mark.parametrize('got, same, says', [
    (('other', ['Simon Vance'], ''), 'proven', 'unsure'), (('other', ['Simon Vance'], 'length'), 'proven', 'unsure'), (('other', ['Simon Vance'], 'edition:B00000BBBB'), 'proven', 'unsure'),
    (('asin', [], ''), 'proven', 'same'), (('other', ['Simon Vance'], 'keep'), 'proven', 'other'), (('main', ['Simon Vance'], 'keep'), 'proven', 'main'),
    (('other', ['Simon Vance'], ''), '', 'other'), (('asin', [], ''), '', 'asin'), (('review', ['Simon Vance'], ''), 'proven', 'review')])
def test_one_place_asks_for_the_proof(monkeypatch, got, same, says):
    monkeypatch.setattr(SC, '_judge', lambda *a: got); e = {'intro': 'a', 'credits': 'b', 'heard': ['Simon Vance']}
    assert SC.judge(A, e, {'asin': 'B00000AAAA', 'same': same, 'pub': None, 'houses': [], 'aud': None})[0] == says


@pytest.mark.parametrize('got, better, says', [(('other', ['Simon Vance'], ''), False, 'review'), (('asin', [], ''), False, 'review'), (('other', ['Simon Vance'], ''), True, 'other'), (('other', ['Simon Vance'], 'edition:B0'), False, 'other')])
def test_the_own_house_made_it(monkeypatch, got, better, says):
    def j(A_, e, x): x['better'] = better; return got
    monkeypatch.setattr(SC, '_judge', j); e = {'intro': 'Clipper Audio presents The Tide by Ann Moon, read by Simon Vance.', 'credits': '', 'heard': ['Simon Vance']}
    assert SC.judge(A, e, {'asin': 'B00000AAAA', 'pub': None, 'houses': ['Clipper Audio'], 'aud': {'narrators_raw': ['George Guidall']}})[0] == says


def test_the_proof_needs_no_stored_answer(tmp_path, monkeypatch):
    monkeypatch.setattr(GA, 'verdict3374', lambda A_, b: {'kind': 'edition', 'asin': 'B00000AAAA', 'basis': ['sample']}); it = {'id': 'q', 'media': {'duration': 36000}}; e = {'intro': 'This is Audible.', 'credits': ''}
    assert SC.same3385(A, e, 'l_q', it, None, 'B00000AAAA') and SC.same3385(A, e, 'l_q', it, {'asin': 'B00000BBBB', 'runtime_sec': 36000}, 'B00000AAAA')
    monkeypatch.setattr(GA, 'verdict3374', lambda A_, b: {}); aud = {'asin': 'B00000AAAA', 'runtime_sec': 36030}
    assert SC.same3385(A, e, 'l_q', it, aud, 'B00000AAAA') and not SC.same3385(A, e, 'l_q', it, aud, 'B00000BBBB') and not SC.same3385(A, e, 'l_q', it, {**aud, 'runtime_sec': 36070}, 'B00000AAAA') and not SC.same3385(A, {**e, 'intro': 'x'}, 'l_q', it, aud, 'B00000AAAA')


@pytest.mark.parametrize('text, left', [
    ('A war story. Read by George Guidall.', None), ('<p>A war story. Read by George Guidall.</p>', None), ('Read by George Guidall.', None), ('<p>Read by George Guidall.</p>─────<br>Audible 4.5', None),
    ('Tor presents The Tide by J. R. R. Moon, read by George Guidall.<br />A storm comes over the quiet harbour.', 'A storm comes over the quiet harbour.'),
    ('<p>Read by George Guidall</p><p>A storm comes over the quiet harbour.</p>', '<p>A storm comes over the quiet harbour.</p>'), ('He was read by George Guidall as a boy in the quiet harbour.', None)])
def test_the_line_about_the_reader(text, left): assert SC.without3385(text, ['George Guidall']) == (text if left is None else left)


@pytest.mark.parametrize('com, uk, heard, twice, found', [
    (['Bruno Roubicek'], [], LOST, True, True), (['Bruno Roubicek'], ['Bruno Rubicek'], LOST, True, False), (['Bruno Roubicek'], None, LOST, True, None), (['Bruno Roubicek'] * 50, [], LOST, True, False),
    (['Bruno Roubicek'], [], LOST[:1], False, False), (['Bruno Roubicek'], [], ['Bruno Roubicek'], False, True), (['Bruno Roubicek'], [], LOST[:1], True, True)])
def test_the_only_one(shop, com, uk, heard, twice, found):
    shop.shop.update({h: r if r is None else [P(f'Book {i}', [n]) for i, n in enumerate(r)] for h, r in (('api.audible.com', com), ('api.audible.co.uk', uk))})
    r = SN.by_author3385(A, heard, ['Ann Moon'], twice); assert r is None if found is None else bool(r['p']) is found


def test_the_recording_says_it_is_audibles(shop):
    quiet(shop, ['George Guidall'], ['Simon Vance'], file_mins=604); shop.file['q']['intro'] = 'This is Audible. ' + T[0].format('Simon Vance'); assert shop.run()[('q', 'asin')] == ''  # four minutes apart: another one all the same


@pytest.mark.parametrize('text, out', [
    ('<p>A House presents X by Y, read by George Guidall.</p><p>A storm comes.</p>', '<p>A storm comes.</p>'), ('A storm comes.<br />Narrated by George Guidall', 'A storm comes.<br />'), ('He was read by George Guidall every day.<br />B', 'He was read by George Guidall every day.<br />B'),
    ('Story, read by George Guidall and Tom Hanks.', 'Story, read by George Guidall and Tom Hanks.'), ('', '')])
def test_a_line_that_only_names_the_old_reader(text, out): assert SC.without3385(text, ['George Guidall']) == out


# ------------------------------------------------------------------------------------------------ what is said about it
def test_an_asin_taken_away_is_told_to_the_chain(shop, tmp_path, monkeypatch, caplog):
    caplog.set_level('INFO'); monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); shop.shop.update(UK); k = two(shop); shop.run()
    line = "ASIN B00000AAAA taken off: heard Bruno Roubicek, so far George Guidall, this file 608 min, Audible's edition 600 min (George Guidall)"
    assert any('George Guidall -> Bruno Roubicek' in r.message and 'read by George Guidall and has 600 min, this file 608' in r.message for r in caplog.records); e = SC.told3385(A)[k]
    assert e['fix'] == 'look' and e['kind'] == 'asin_taken' and e['reason'] == line and e['review'][0]['candidate'] == 'B00000AAAA' and SC.told3385(A, now=SC.time.time() + 15 * 86400) == {}


def test_a_dry_run_tells_nobody(shop, tmp_path, monkeypatch):
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'DRY_RUN', True); shop.shop.update(UK); two(shop); shop.run(); assert not (tmp_path / SC.TAKEN3385).exists()


def test_the_chain_reads_it_in_review_json(tmp_path, monkeypatch):
    for n, f in (('REDOWNLOAD_FILE', 'rd.json'), ('REVIEW_FILE', 'q.json'), ('RESULTS_FILE', 'r.json'), ('ITEM_PATHS_FILE', 'i.json'), ('REVIEW_EXPORT_FILE', 'review.json')): monkeypatch.setattr(A, n, str(tmp_path / f))
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A, 'broken_audio', lambda: [])
    (tmp_path / 'rd.json').write_text(json.dumps({'l_b': {'item_id': 'b', 'kind': 'chapters', 'reason': 'x'}})); (tmp_path / 'q.json').write_text('[]')
    (tmp_path / SC.TAKEN3385).write_text(json.dumps({q: {'ts': SC.time.time(), 'title': q, 'asin': 'B0', 'reason': 'why'} for q in ('l_a', 'l_b')}))
    A.export_review(); out = json.loads((tmp_path / 'review.json').read_text())
    assert out['l_a']['fix'] == 'look' and out['l_b']['fix'] == 'download' and [x['kind'] for x in out['l_b']['review']] == ['asin_taken']


@pytest.mark.parametrize('heard, shown, known, listed', [
    ('Michael Page', 'Michael Kramer', True, True), ('Michael Page', 'Michael Kramer', False, False),  # known / a name nobody has: the log says it, nobody could decide it
    ('Kate Redding', 'Kate Reading', True, False), ('Michael Page', 'George Guidall', True, None)])
def test_the_same_first_name_is_not_lost(lab, monkeypatch, heard, shown, known, listed):
    monkeypatch.setattr(GA, '_VERDICTS', {}); quiet(lab, [shown], [heard], file_mins=608)
    if known: [lab.book(f'o{i}', t, 'Ben Moon', [heard], asin=f'B00000000{i}') for i, t in enumerate(('Tai-Pan', 'Whirlwind'))]
    got = lab.run()
    if listed is None: assert got[('q', 'narrators')] == [heard] and got[('q', 'asin')] == ''
    else: assert got == {} and lab.md('q')['asin'] == 'B00000AAAA' and (len(lab.reviews()) == 1) is listed
