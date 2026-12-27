"""F1950 - F1961: the manga libraries (manga_meta.py). Sources are played from here, nothing goes out."""
import copy, json, os, re, sys, time
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import abs_ratings as A
import brake as BR
import ebook_meta as E
import manga_meta as M

LIB, AU = 'mm', 'Koyoharu Gotouge'


def item(i, folder, title=None, series='Demonslayer', seq=None, author=AU, tags=(), **md):
    return {'id': f'i{i}', 'path': f'/data/{author}/{folder}', 'addedAt': 1000, 'media': {'tags': list(tags), 'metadata': {
        'title': title or folder, 'subtitle': None, 'authors': [{'id': 'a', 'name': author}], 'series': [{'id': 's', 'name': series, 'sequence': seq or str(i)}], 'publishedYear': '0101', 'publisher': None,
        'isbn': None, 'language': 'eng', 'genres': [], 'description': None, **md}}}


def track(name, n, author='Koyoharu Gotouge', isbn='9781974700523', desc=None, votes=100, **kw):
    text = desc or f'Tanjiro number {n} fights the demons of the night and the lord of the castle in this volume of the story.'
    return {'kind': 'ebook', 'trackName': name.replace('#', str(n)), 'artistName': author, 'description': text, 'releaseDate': '2018-07-03T07:00:00Z', 'averageUserRating': 4.5, 'userRatingCount': votes,
            'artworkUrl100': f'https://is1.mzstatic.com/image/thumb/x/{isbn}.jpg/100x100bb.jpg', **kw}


DS = 'Demon Slayer: Kimetsu no Yaiba, Vol. #'
WIKI = '''==Volumes==
{{Graphic novel list/header|Language=English}}
{{Graphic novel list | VolumeNumber = 1 | OriginalRelDate = June 3, 2016 | LicensedRelDate = July 3, 2018 | LicensedISBN = 978-1-974700-52-3 | LicensedTitle = Cruelty (The Cruel) }}
{{Graphic novel list | VolumeNumber = 2 | OriginalRelDate = August 4, 2016 | LicensedRelDate = September 4, 2018 | LicensedISBN = 978-1-974700-53-0 | LicensedTitle = It Was You }}
{{Graphic novel list | VolumeNumber = 3 | OriginalRelDate = October 4, 2016 | LicensedRelDate = November 6, 2018 | LicensedISBN = 978-1-974700-54-7 | LicensedTitle = Believe in Yourself }}
==Light novels==
{{Graphic novel list | VolumeNumber = 1 | OriginalRelDate = February 4, 2019 | LicensedISBN = 978-1-974700-55-4 | LicensedTitle = A Novel }}
'''
ARTICLE = "'''Demon Slayer''' is written by [[Koyoharu Gotouge]]. {{Infobox animanga/Print | publisher_en = {{English manga publisher | NA = [[Viz Media]] }} }}"


class Net:
    """ask() of the module: Apple, Wikipedia, AniList."""
    def __init__(s, down=()): s.down, s.calls = set(down), []; s.tracks = [track(DS, n, isbn=i) for n, i in ((1, '9781974700523'), (2, '9781974700530'), (3, '9781974700547'))]; s.pages = {'List of Demon Slayer: Kimetsu no Yaiba chapters': WIKI, 'Demon Slayer: Kimetsu no Yaiba': ARTICLE}

    def __call__(s, host, url, **kw):
        s.calls.append(host)
        if host in s.down: raise M.Away('HTTP 503')
        if host == 'itunes.apple.com': return {'results': copy.deepcopy(s.tracks)}
        if host == 'en.wikipedia.org':
            ask = kw['params']['titles'].split('|'); return {'query': {'pages': [{'title': t, 'pageprops': {'wikibase_item': 'Q24862683' if t == 'Demon Slayer: Kimetsu no Yaiba' else 'Q1'}, 'revisions': [{'slots': {'main': {'content': s.pages[t]}}}]} if t in s.pages else {'title': t, 'missing': True} for t in ask]}}
        return {'data': {'Page': {'media': [{'id': 1, 'format': 'MANGA', 'title': {'english': 'Demon Slayer: Kimetsu no Yaiba', 'romaji': 'Kimetsu no Yaiba'}, 'synonyms': [], 'genres': ['Action', 'Supernatural', 'Ecchi'],
                                              'staff': {'edges': [{'role': 'Story & Art', 'node': {'name': {'full': 'Koyoharu Gotouge'}}}, {'role': 'Translator (English)', 'node': {'name': {'full': 'John Werry'}}}]}}]}}}


class Abs:
    def __init__(s, its): s.its = {i['id']: i for i in its}; s.writes = []; s.listed = []

    def get(s, url, **kw): s.listed.append(url); return Res({'results': [{'id': i} for i in s.its]})
    def post(s, url, **kw): return Res({'libraryItems': [copy.deepcopy(s.its[i]) for i in kw['json']['libraryItemIds']]})
    def patch(s, url, **kw):
        i = url.split('/')[-2]; md = copy.deepcopy(kw['json']['metadata']); s.writes.append((i, md)); s.its[i]['media']['metadata'].update(md); return Res({})


class Res:
    def __init__(s, j): s.j, s.status_code, s.text, s.content = j, 200, '', b''
    def json(s): return s.j


@pytest.fixture
def world(tmp_path, monkeypatch):
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'CHANGES_FILE', str(tmp_path / 'changes.jsonl'), raising=False)
    for k, v in dict(DRY_RUN=False, LIBRARY_IDS=['a'], EBOOK_LIBRARY_IDS=['e'], UPDATE_COVERS=False, FILL_COVERS=False, MANUAL_FIELDS={}, RATING_POSITION='bottom', RATING_MIN_COUNT=0).items(): monkeypatch.setattr(A, k, v)
    monkeypatch.setattr(A, 'scan_gate', lambda *a, **k: None); monkeypatch.setattr(E, 'A', A, raising=False)
    journal = []; monkeypatch.setattr(A, 'journal_change', lambda iid, key, title, field, old, new, source='', extra=None, **k: journal.append((iid, field, source)))

    def make(its, **kw):
        net, abs_ = Net(**kw), Abs(its); monkeypatch.setattr(M, 'ask', net); monkeypatch.setattr(A, 'abs_session', abs_); return net, abs_, journal
    return make


def three(**kw): return [item(n, f'Demon Slayer Vol0{n} (4{n})', **kw) for n in (1, 2, 3)]


# ---------------------------------------------------------------- F1951: name and number of a volume
@pytest.mark.parametrize('text,want', [('Berserk v25 (148)', ('Berserk', '25')), ('Vol. 96 (253)', ('', '96')), ('Demon Slayer Vol01 (31)', ('Demon Slayer', '1')), ('Jujutsu Kaisen v00 (78)', ('Jujutsu Kaisen', '0')),
                                       ('One Piece, Vol. 100', ('One Piece', '100')), ('Dragon Ball Z v01 (65)', ('Dragon Ball Z', '1')), ('Akira', None)])
def test_split_volume(text, want): assert M.split_volume(text) == want


def test_the_folder_counts_not_the_number_in_abs():
    assert M.volume1950(item(1, 'Attack on Titan v17 (110)', series='Attack on Titan', seq='19'))[1] == '17'


def test_two_numbers_are_none(): assert M.volume1950(item(1, 'Berserk v25 (1)', title='Berserk v26'))[1] is None


# ---------------------------------------------------------------- F1952: Apple Books
def test_series_name_goes_on_behind_ours():
    rows = M.apple_rows([track(DS, 1), track(DS, 2), track('Demon Slayer: Kimetsu Academy, Vol. #', 1)], [AU])
    assert M.pick_name(['Demon Slayer'], rows, {'1', '2'}) == 'Demon Slayer: Kimetsu no Yaiba'
    assert M.pick_name(['Demon Slayer'], rows, {'1'}) is None  # two series have a volume 1: no proof


def test_other_series_language_and_author_are_out():
    rows = M.apple_rows([track('Dragon Ball Z, Vol. #', 1, 'Akira Toriyama'), track('Dragon Ball #', 1, 'Akira Toriyama', isbn='9783551766403'), track('Dragon Ball, Vol. #', 1, 'Akira Toriyama & Someone', isbn='9781569319208'),
                         track('Dragon Ball, Vol. #', 2, 'Another One')], ['Akira Toriyama'])
    assert {n: set(v) for n, v in rows.items()} == {'Dragon Ball Z': {'1'}, 'Dragon Ball': {'1'}} and M.pick_name(['Dragon Ball'], rows, {'1'}) == 'Dragon Ball'


def test_without_an_isbn_the_text_shows_the_language():
    x = [track('Attack on Titan Volume #', 1, isbn='001xaj86'), track('Attack on Titan #', 2, isbn='001xaj87', desc='Die Menschheit kämpft gegen die Titanen, und der junge Eren schwört Rache für seine Mutter.')]
    assert {n: set(v) for n, v in M.apple_rows(x, [AU]).items()} == {'Attack on Titan': {'1'}}


# ---------------------------------------------------------------- F1954: the text of a volume
@pytest.mark.parametrize('raw,want', [
    ('BIRTH OF A MONSTER<br />The Colossal Titan has breached the wall.', '<p>BIRTH OF A MONSTER<br>The Colossal Titan has breached the wall.</p>'),
    ('TRAITOR The last thing Eren remembers.', '<p>TRAITOR<br>The last thing Eren remembers.</p>'),
    ('Guts fights on.<br /><br />FOR MATURE READERS.', 'Guts fights on.'),
    ('Anime Season 2 coming in April 2017!<br /><br />The mysteries are being revealed.', 'The mysteries are being revealed.'),
    ('Guts reaches the isle.<br /><br />“The Godfather of manga.”<i>—anime-planet</i><br /><br />The inspiration for three anime feature films.', 'Guts reaches the isle.'),
    ('The last battle rages!The final volume of the story!', 'The last battle rages! The final volume of the story!'),
    ('A hero from Mt. Natagumo. He is D.Luffy.', 'A hero from Mt. Natagumo. He is D.Luffy.')])
def test_text(raw, want): assert M.text1954(raw) == want


def test_a_text_of_two_volumes_is_the_series():
    s, own = 'In a world where cursed spirits feed on unsuspecting humans, fragments of the demon were lost.', 'Yuji Itadori and his classmates are fighting two of the three reincarnated brothers today.'
    assert M.texts({'10': {'desc': s}, '12': {'desc': s}, '8': {'desc': own}}) == {'8': own}


# ---------------------------------------------------------------- F1953: Wikipedia
def test_rows_first_publication_title_isbn_and_no_novels():
    r = M.rows_of('Demon Slayer: Kimetsu no Yaiba', 'List of Demon Slayer: Kimetsu no Yaiba chapters', WIKI)
    assert r['1'] == {'y': 2016, 'sub': 'Cruelty', 'isbn': '9781974700523'} and set(r) == {'1', '2', '3'} and r['2']['sub'] == 'It Was You'


def test_typing_errors_of_the_list_are_left_out():
    r = M.sane({'1': {'y': 2016, 'sub': '', 'isbn': 'x'}, '2': {'y': 2061, 'sub': '', 'isbn': 'y'}, '3': {'y': 2016, 'sub': '', 'isbn': 'y'}})
    assert r['2']['y'] is None and r['1']['y'] == r['3']['y'] == 2016 and [r[n]['isbn'] for n in '123'] == ['x', '', '']


@pytest.mark.parametrize('t', ['{{English manga publisher | NA = [[Viz Media]] }}', '{{English manga publisher\n | AUS = [[Madman Entertainment]]\n | [[Northern America|NA]]/[[United Kingdom|UK]]|[[Viz Media]]\n}}'])
def test_house(t): assert M.house('x ' + t) == 'VIZ Media'


def test_another_work_of_that_name_is_not_ours(world):
    net, _, _ = world(three()); net.pages['Demon Slayer: Kimetsu no Yaiba'] = 'A film by [[Somebody Else]].'; assert M.ask_wiki('Demon Slayer: Kimetsu no Yaiba', [AU], {'1'}) == {'pub': '', 'q': '', 'vols': {}}


# ---------------------------------------------------------------- the step
def test_first_run_then_nothing(world):
    net, abs_, journal = world(three()); st = M.run(A, [LIB]); m = abs_.its['i2']['media']['metadata']
    assert st['books'] == 3 and m['title'] == 'Demon Slayer: Kimetsu no Yaiba, Vol. 02' and m['subtitle'] == 'It Was You' and m['publishedYear'] == '2016' and m['publisher'] == 'VIZ Media'
    assert m['isbn'] == '9781974700530' and m['language'] == 'English' and m['genres'] == ['Adventure', 'Supernatural', 'Manga'] and m['series'] == [{'name': 'Demon Slayer: Kimetsu no Yaiba', 'sequence': '2'}]
    assert 'Tanjiro number 2' in m['description'] and 'Apple Books (100):' in m['description'] and {s for *_, s in journal} == {M.SRC}
    n, c = len(abs_.writes), len(net.calls); M.run(A, [LIB]); assert (len(abs_.writes), len(net.calls)) == (n, c)  # nothing more, nobody asked again


def test_an_outage_is_no_not_found(world):
    net, abs_, _ = world(three(), down=['itunes.apple.com']); M.run(A, [LIB]); assert not abs_.writes
    s = next(iter(json.load(open(os.path.join(A.SCRIPT_DIR, M.FILE)))['series'].values())); assert 't' not in s['src']['apple']
    net.down.clear(); d = json.load(open(os.path.join(A.SCRIPT_DIR, M.FILE))); next(iter(d['series'].values()))['src']['apple']['away'] = 1; json.dump(d, open(os.path.join(A.SCRIPT_DIR, M.FILE), 'w'))
    M.run(A, [LIB]); assert len(abs_.writes) == 3


def test_one_source_away_the_others_count(world):
    net, abs_, _ = world(three(), down=['en.wikipedia.org']); M.run(A, [LIB]); m = abs_.its['i1']['media']['metadata']; assert m['title'].endswith('Vol. 01') and m['publishedYear'] == '0101' and not m['isbn']


def test_what_a_source_said_is_only_filled_up(world):
    net, abs_, _ = world(three()); M.run(A, [LIB]); n = len(abs_.writes); p = os.path.join(A.SCRIPT_DIR, M.FILE); d = json.load(open(p))
    for a in next(iter(d['series'].values()))['src'].values(): a['t'] = 1
    json.dump(d, open(p, 'w')); net.pages['List of Demon Slayer: Kimetsu no Yaiba chapters'] = WIKI.replace('June 3, 2016', 'June 3, 2010').replace('It Was You', 'VANDAL'); M.run(A, [LIB])
    assert len(net.calls) > 3 and len(abs_.writes) == n


@pytest.mark.parametrize('tag,field', [('lock_title', 'title'), ('lock_title', 'subtitle'), ('lock_year', 'publishedYear'), ('lock_description', 'description'), ('lock_series', 'series'), ('lock_metadata', 'publisher')])
def test_locks(world, tag, field):
    _, abs_, _ = world(three(tags=[tag])); M.run(A, [LIB]); assert all(field not in w for _, w in abs_.writes) and (tag == 'lock_metadata' or abs_.writes)


def test_lock_all(world): _, abs_, _ = world(three(tags=['lock_all'])); M.run(A, [LIB]); assert not abs_.writes


def test_your_values_stay(world, monkeypatch):
    monkeypatch.setattr(A, 'MANUAL_FIELDS', {f'{LIB}_i1': {'title': {'value': 'x'}}}); _, abs_, _ = world(three()); M.run(A, [LIB]); assert 'title' not in dict(abs_.writes)['i1']
    abs_.its['i2']['media']['metadata'].update(title='Mine', subtitle=''); abs_.writes.clear(); M.run(A, [LIB]); assert not abs_.writes


def test_a_new_volume_is_found_and_only_its_series_is_asked(world):
    net, abs_, _ = world(three()[:2]); M.run(A, [LIB]); c = len(net.calls); M.run(A, [LIB], new_only=True); assert len(net.calls) == c
    x = three()[2]; abs_.its[x['id']] = x; abs_.writes.clear(); M.run(A, [LIB], new_only=True); assert [i for i, _ in abs_.writes] == ['i3']


def test_dry_run_writes_nothing(world, monkeypatch):
    monkeypatch.setattr(A, 'DRY_RUN', True); _, abs_, _ = world(three()); st = M.run(A, [LIB], True); assert st['books'] == 3 and not abs_.writes and not os.path.exists(os.path.join(A.SCRIPT_DIR, M.FILE))


def test_other_libraries_are_never_asked(world):
    _, abs_, _ = world(three()); assert not M.run(A, ['a', 'e']) and not abs_.listed


def test_gaps_and_doubles_are_told(world, caplog):
    import logging
    caplog.set_level(logging.INFO); its = [three()[0], three()[2], {**three()[2], 'id': 'i9'}]; world(its); st = M.run(A, [LIB]); assert st['gaps'] == 1 and st['doubles'] == 1


def test_a_first_fill_is_no_mass_change(world):
    """F922: the first values of 150 volumes are no mass change (above the limits of 40 and 100 a day)."""
    its = [item(n, f'Demon Slayer v{n:03d} (1)') for n in range(1, 151)]; net, abs_, _ = world(its); net.tracks = [track(DS, n) for n in range(1, 151)]
    st = M.run(A, [LIB]); assert st['books'] == 150


# ---------------------------------------------------------------- F1957: covers, F1955: rating, F1958: the author task
def test_cover_address(): assert M.cover_url('https://is1.mzstatic.com/a/9781974700523.jpg/100x100bb.jpg') == 'https://is1.mzstatic.com/a/9781974700523.jpg/2000x2000bb.jpg' and M.cover_url('x') == ''


def test_cover_only_when_it_is_another_or_larger(monkeypatch):
    size = {b'o': (300, 450), b'n': (1333, 2000), b's': (500, 750), b'g': (1200, 1800)}; monkeypatch.setattr(E, 'image_size742', size.get); monkeypatch.setattr(E, 'cover_bad750', lambda b: ''); same = [True]
    monkeypatch.setattr(E, 'same_picture763', lambda a, b, l=48: same[0])
    assert M.cover1957(E, None, b'n') and M.cover1957(E, b'o', b'n') and not M.cover1957(E, b'g', b'n') and not M.cover1957(E, b'o', b's'); same[0] = False; assert M.cover1957(E, b'g', b'n') == 'another picture'


def test_few_votes_no_rating(world):
    net, abs_, _ = world(three()); net.tracks = [track(DS, n, votes=5) for n in (1, 2, 3)]; M.run(A, [LIB]); assert 'Apple Books' not in abs_.its['i1']['media']['metadata']['description']


def test_the_rating_block_is_known():
    t = A.RB.join('Text.', f'{A.BLOCK_RULE} Ratings & Infos {A.BLOCK_RULE}<br>Apple Books (100):<br>🏆 4.5 / 5 - Rating<br>{A.BLOCK_END}', 'bottom'); assert A.RB.without(t).replace('<br>', '') == 'Text.'


def test_the_author_task_does_not_make_new_books_of_them(monkeypatch):
    seen = []; monkeypatch.setattr(A, 'MANGA_LIBRARY_IDS', [LIB]); monkeypatch.setattr(sys.modules.get('new_books') or __import__('new_books'), 'note', lambda l, i: seen.append(l)); monkeypatch.setattr(E, 'A', A, raising=False)
    monkeypatch.setattr(A, 'abs_session', Abs([])); E.items(LIB); E.items('e'); assert seen == ['e']


def test_the_series_entry_names_the_author(world, monkeypatch):
    """F1958: no volume has a Wikidata entry; the article of the series does, and F1680 goes from there to the person."""
    import author_sources as S, authors_meta as AM
    net, abs_, _ = world(three()); M.run(A, [LIB]); S.bind(AM); monkeypatch.setattr(AM, 'A', A); monkeypatch.setattr(A, 'MANGA_LIBRARY_IDS', [LIB]); monkeypatch.setattr(S.YS, 'cached', lambda k: {})
    assert S.works_of([{'key': f'{LIB}_i1'}, {'key': f'{LIB}_i2'}]) == ['Q24862683'] and S.works_of([{'key': f'{LIB}_nobody'}, {'key': 'e_i1'}]) == []


def test_named_everywhere():
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); assert 'manga_meta.py' in open(os.path.join(root, 'Dockerfile')).read() and 'manga_meta.py' in open(os.path.join(root, '.github/workflows/docker.yml')).read()
    from webui import core; assert any(f[0] == 'MANGA_LIBRARY_IDS' and f[3] == '' for f in core.FIELDS)  # no library by default: the first run starts when somebody names one



# ---------------------------------------------------------------- the second review (2026-12-25)
def state(): return json.load(open(os.path.join(A.SCRIPT_DIR, M.FILE)))


def test_the_question_mark_before_the_praise_stays():
    assert M.text1954('Who else might be an enemy? ? ? PRAISE FOR THE HIT ANIME "Good."') == 'Who else might be an enemy?' and M.text1954('Who else is it? PRAISE FOR THE HIT ANIME "Good."') == 'Who else is it?'


@pytest.mark.parametrize('n,held,titles,want', [(116, '7', [], 3), (43, '7', [], 2), (5, '120', [], 3), (43, '7', ['X, Vol. 007'], 3)])
def test_digits_follow_the_volumes_the_series_has(n, held, titles, want):
    assert M.digits1951({'name': 'X', 'vols': {str(i): {} for i in range(n)}, 'src': {'wiki': {'t': 1}}}, {held}, titles) == want


def test_digits_never_shrink_and_wait_for_the_list():
    s = {'name': 'X', 'vols': {str(i): {} for i in range(1, 99)}}; assert M.digits1951(s, {'7'}, []) is None and 'title' not in M.wanted({**s, 'vols': {'7': {'sub': 'A'}}}, '7', None, {}, A)
    s['vols'].update({str(i): {} for i in range(99, 117)}); assert M.digits1951(s, {'7'}, []) == 3; s['vols'] = {'7': {}}; assert M.digits1951(s, {'7'}, []) == 3


def test_volume_0_has_its_own_title(world):
    net, abs_, _ = world([item(0, 'Demon Slayer v00 (1)'), *three()]); net.tracks.append(track('Demon Slayer: Kimetsu no Yaiba #', 0, isbn='9781974700554')); M.run(A, [LIB]); m = abs_.its['i0']['media']['metadata']
    assert m['title'] == 'Demon Slayer: Kimetsu no Yaiba 0' and m['series'][0]['sequence'] == '0' and abs_.its['i1']['media']['metadata']['title'].endswith(', Vol. 01'); n = len(abs_.writes); M.run(A, [LIB]); assert len(abs_.writes) == n


@pytest.mark.parametrize('folder', ['Demon Slayer (Omnibus) v01', 'Demon Slayer v01 (3-in-1)', 'Demon Slayer Box Set v01', 'Demon Slayer Full Color v01', 'Demon Slayer Deluxe Edition v01', 'Demon Slayer v01-03 (9)', 'Demon Slayer Chapter 1',
                                    'Demon Slayer Light Novel v01', 'Demon Slayer Academy v01'])
def test_other_editions_and_kinds_are_left_alone(world, folder): _, abs_, _ = world([item(1, folder, title='Vol. 1' if '-03' not in folder else None), *three()[1:]]); M.run(A, [LIB]); assert 'i1' not in dict(abs_.writes) and 'i2' in dict(abs_.writes)


@pytest.mark.parametrize('folder', ['Mob Psycho 100 v01 (3)', 'Kaiju No. 8 v03', "JoJo's Bizarre Adventure Part 5 v01", '86 v02', 'In Color of Rain v01', 'Vol. 96 (253)'])
def test_ordinary_names_are_no_special_edition(folder): assert not M.special1951(item(1, folder))


def test_the_novel_of_the_same_name_is_out():
    novel = [track('Demon Slayer: Kimetsu no Yaiba: Volume #', n, genres=['Light Novels', 'Books', 'Comics & Graphic Novels', 'Manga'], desc=f'The novel number {n} of the story and the end of the night, a text with more of the words.') for n in (1, 2, 3, 4)]
    manga = [track(DS, n, genres=['Manga', 'Books', 'Comics & Graphic Novels']) for n in (1, 2)]; name = 'Demon Slayer: Kimetsu no Yaiba'
    assert M.pick_name([name], M.apple_rows(novel + manga, [AU]), {'1'}) == name and [*M.apple_rows(novel + manga, [AU])] == [name]
    for x in novel: x.pop('genres')
    assert M.pick_name([name], M.apple_rows(novel + manga, [AU]), {'1'}) is None  # nothing says which is ours


def test_a_lost_state_file_keeps_your_values_and_the_brake(world, monkeypatch):
    """The journal says what this step wrote: a value that says something else is yours, and no volume is 'new' again."""
    net, abs_, _ = world(three()); real = []; monkeypatch.setattr(A, 'journal_change', lambda iid, key, title, field, old, new, source='', extra=None, **k: real.append({'key': key, 'field': field, 'old': old, 'new': new, 'source': source, 'dry_run': False})); M.run(A, [LIB])
    with open(A.CHANGES_FILE, 'w') as f: f.write(''.join(json.dumps(e) + '\n' for e in real))
    os.remove(os.path.join(A.SCRIPT_DIR, M.FILE)); abs_.its['i2']['media']['metadata'].update(title='Mine', publishedYear='1999'); abs_.writes.clear(); BR.RUN.added.clear()
    M.run(A, [LIB]); assert not abs_.writes and not BR.RUN.added and all(x['n'] for x in state()['items'].values())


def test_after_the_first_time_changes_count(world):
    net, abs_, _ = world(three()); M.run(A, [LIB]); BR.RUN.added.clear(); M.run(A, [LIB]); assert not BR.RUN.added


def test_a_value_you_set_before_the_source_had_one_is_yours(world):
    net, abs_, _ = world(three(), down=['en.wikipedia.org']); M.run(A, [LIB]); abs_.its['i1']['media']['metadata'].update(publishedYear='2015', subtitle='Mine'); net.down.clear(); p = os.path.join(A.SCRIPT_DIR, M.FILE); d = state()
    next(iter(d['series'].values()))['src']['wiki']['away'] = 1; json.dump(d, open(p, 'w')); M.run(A, [LIB]); m = abs_.its['i1']['media']['metadata']
    assert (m['publishedYear'], m['subtitle'], m['isbn']) == ('2015', 'Mine', '9781974700523') and abs_.its['i2']['media']['metadata']['publishedYear'] == '2016'  # '0101' was there at our first look


def test_empty_fields_after_an_outage_are_not_written(world):
    net, abs_, _ = world(three()); M.run(A, [LIB]); abs_.writes.clear()
    for i in abs_.its.values(): i['media']['metadata'].update(title=None, subtitle=None, series=[], publishedYear=None, publisher=None, isbn=None, genres=[], description=None)
    M.run(A, [LIB]); assert not abs_.writes


def test_one_broken_series_does_not_stop_the_others(world, monkeypatch):
    net, abs_, _ = world([item(9, 'Akira v01', series='Akira'), *three()]); real = M.learn; monkeypatch.setattr(M, 'learn', lambda s, names, *a, **k: 1 / 0 if names[0] == 'Akira' else real(s, names, *a, **k)); st = M.run(A, [LIB])
    assert st['failed'] == 1 and len(abs_.writes) == 3 and 'i9' in state()['items']  # known: the quick mode does not start a run every ten minutes


def test_an_author_with_other_books_is_not_taken_from_a_manga(world, monkeypatch):
    import author_sources as S, authors_meta as AM
    net, abs_, _ = world(three()); M.run(A, [LIB]); S.bind(AM); monkeypatch.setattr(AM, 'A', A); monkeypatch.setattr(A, 'MANGA_LIBRARY_IDS', [LIB]); monkeypatch.setattr(S.YS, 'cached', lambda k: {}); assert S.works_of([{'key': f'{LIB}_i1'}, {'key': 'e_i7'}]) == []


# found with series that are not held yet (Apothecary Diaries, Fullmetal Alchemist, Slime, Death Note), 2026-12-25
def test_a_novel_filed_under_manga_too_is_out(): assert not M.apple_rows([track('The Apothecary Diaries: Volume #', 1, genres=['Sci-Fi & Fantasy', 'Books', 'Comics & Graphic Novels', 'Manga'])], [AU])


def test_two_houses_in_one_line_are_none(): assert M.house('{{English manga publisher | NA = [[Viz Media]] [[Yen Press]] }}') == '' and M.house('{{English manga publisher | NA = [[Yen Press]] }}') == 'Yen Press'


@pytest.mark.parametrize('makers,shop,have,want', [(['Hiromu Arakawa'], ['Hiromu Arakawa', 'Akira Watanabe'], ['Hiromu Arakawa'], ['Hiromu Arakawa']), (['Fuse', 'Taiki Kawakami'], ['FUSE', 'TAIKI KAWAKAMI'], ['Fuse'], ['Fuse', 'Taiki Kawakami']),
                                                   ([], ['Tsugumi Ohba'], ['Tsugumi Ohba', 'Takeshi Obata'], None), (['Tsugumi Ohba', 'Takeshi Obata'], ['Tsugumi Ohba'], ['Tsugumi Ohba', 'Takeshi Obata'], ['Tsugumi Ohba', 'Takeshi Obata'])])
def test_who_is_an_author(makers, shop, have, want): assert M.wanted({'name': 'X', 'makers': makers, 'vols': {'1': {'au': shop, 'main': shop}}}, '1', 2, {'authors': have}, A).get('authors') == want


def test_capitals_of_the_folder(monkeypatch):
    monkeypatch.setattr(M, 'ask', lambda *a, **k: {'results': [track('That Time I got Away, Vol. #', 1)]}); assert M.ask_apple(['That Time I Got Away'], [AU], {'1'})['name'] == 'That Time I Got Away' and M.ask_apple(['that time i got away'], [AU], {'1'})['name'] == 'That Time I got Away'


def test_a_series_beside_ours_is_not_ours(world, monkeypatch):
    """'Overlord' became 'Overlord: The Undead King Oh!': the only one in the shop that goes on behind the name."""
    net, abs_, _ = world(three()); real = net.__call__
    def beside(host, url, **kw):
        d = real(host, url, **kw)
        if host == 'graphql.anilist.co': d['data']['Page']['media'].append({'id': 2, 'format': 'MANGA', 'title': {'english': 'Demon Slayer', 'romaji': 'x'}, 'synonyms': [], 'genres': [], 'staff': d['data']['Page']['media'][0]['staff']})
        return d
    monkeypatch.setattr(M, 'ask', beside); M.run(A, [LIB]); assert not abs_.writes


def test_manga_in_brackets_is_the_series(): assert [*M.apple_rows([track('Overlord, Vol. # (manga)', 1), track('Overlord, Vol. # (light novel)', 1)], [AU])] == ['Overlord']


def test_the_isbns_name_the_house_first(): assert M.wanted({'name': 'X', 'pub': 'Yen Press', 'vols': {'1': {'isbn': '9781632365064'}}}, '1', 2, {}, A)['publisher'] == 'Kodansha Comics'


def test_f2124_the_run_names_the_volumes_it_saw_for_the_first_time(world):
    net, abs_, _ = world(three()); M.FRESH.clear(); M.run(A, [LIB], new_only=True); assert sorted(M.FRESH) == [f'{LIB}_i1', f'{LIB}_i2', f'{LIB}_i3']; M.FRESH.clear(); M.run(A, [LIB]); assert not M.FRESH


def test_f3018_ignore_taken_off_the_volume_is_written(world, monkeypatch):  # an ignored volume's planned values were noted as ours, then taken for the owner's own
    net, abs_, _ = world(three()); monkeypatch.setattr(A, 'OVERRIDES', {f'{LIB}_i2': {'ignore': True}}); M.run(A, [LIB]); assert not [w for w in abs_.writes if w[0] == 'i2'] and [w for w in abs_.writes if w[0] == 'i1']
    monkeypatch.setattr(A, 'OVERRIDES', {}); M.run(A, [LIB]); assert [w for w in abs_.writes if w[0] == 'i2']
