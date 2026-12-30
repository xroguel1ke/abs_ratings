"""F3374: another version of a product (the importer's verdict): its facts about the play, never those about its recording. F3375: the true reason. No network."""
import json, os, sys
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import abs_ratings as A, abs_series as S, graphic_audio as G

REL = "Douglas Adams/Hitchhiker's Guide (radio plays)/02 - The Hitchhiker's Guide to the Galaxy - The Secondary Phase (Dramatized) {Full Cast}"; KEY = 'graphic_audio/' + REL
SIX = ['Mark Wing-Davey', 'Peter Jones', 'Stephen Moore', 'Susan Sheridan', 'Geoffrey McGivern', 'Simon Jones']
V = {'asin': None, 'data_of': 'B002V0KBTW', 'wanted': 'B002V0KBTW', 'kind': 'other_version', 'basis': ['episodes'], 'duration': 10419.794189, 'narrators': SIX, 'narrators_from': 'file', 'item_id': 'x1', 'time': '2026-12-29 18:10:00'}
TEXT = ('<p><b>A dynamic remastering of the second BBC Radio 4 full-cast serial – Fit the Seventh to Fit the Twelfth – which spawned a phenomenal hitchhiking legend</b></p><p>The second original series of <i>The Hitchhiker’s Guide to the Galaxy </i>remastered by Dirk Maggs (director of the Tertiary, Quandary and Quintessential Phases) '
        'to give a full, vibrant sound, now with Philip Pope’s version of the familiar theme tune and specially re-recorded announcements by John Marsh.</p><p>Stranded on Prehistoric Earth since the end of the first series, Arthur Dent and Ford Prefect are once again trying to hitch their way off the planet. Zaphod finds his visit rudely interrupted.</p>'
        '<p><b>Peter Jones, Simon Jones, Geoffrey McGivern, Mark Wing-Davey, Stephen Moore </b>and a full supporting cast star in these BBC Radio 4 episodes.</p><p>Also included is a bonus 50-minute interview with Douglas Adams –who died in 2001 – in which he discusses his career and work.</p>')
P = {'asin': 'B002V0KBTW', 'title': "The Hitchhiker's Guide to the Galaxy: The Secondary Phase (Dramatized)", 'subtitle': None, 'authors': [{'name': 'Douglas Adams'}], 'narrators': [{'name': n} for n in SIX], 'runtime_length_min': 230, 'host': 'api.audible.com', 'publisher_name': 'BBC Digital Audio', 'isbn': '9781408409091',
     'release_date': '2008-11-14', 'copyright': '(P)2008 BBC', 'language': 'english', 'img': 'https://m.media-amazon.com/images/I/81RNyGLQFpL.jpg', 'publisher_summary': TEXT, 'series': [{'title': "Hitchhiker's Guide (radio plays)", 'sequence': '2'}],
     'category_ladders': [{'ladder': [{'name': 'Science Fiction & Fantasy'}, {'name': 'Science Fiction'}, {'name': 'Humorous'}]}], 'rating': {k: {'average_rating': 4.7, 'num_ratings': 1250} for k in ('overall_distribution', 'performance_distribution', 'story_distribution')}}


def facts(dur=10423.6, **m):
    return G.facts({'id': 'x1', 'path': '/data/media/books/' + KEY, 'relPath': REL, 'media': {'duration': dur, 'metadata': {'title': "The Hitchhiker's Guide to the Galaxy: The Secondary Phase (Dramatized)", 'authors': [{'name': 'Douglas Adams'}], 'narrators': ['Full Cast'], 'genres': ['Audiobook'], **m}, 'audioFiles': [{'metaTags': {}, 'chapters': []}]}})


@pytest.fixture
def sd(monkeypatch, tmp_path):
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); G._VERDICTS.clear()
    def put(x=None, raw=None): (tmp_path / G.VERDICTS3374).write_text(raw if raw is not None else json.dumps(x)); G._VERDICTS.clear(); return tmp_path
    return put


def st(p=P): return {'audible': {f"{h}||B002V0KBTW": {'t': 9e9, 'p': [p] if h.endswith('.com') else []} for h in ('api.audible.com', 'api.audible.co.uk', 'api.audible.de')}, 'books': {}, 'pages': {}, 'people': {}, 'catalog': {'rows': []}}


def test_the_play_not_the_recording(sd):
    sd({KEY: V}); b = facts(); assert b['place'] == KEY
    h = G.version3374(A, b, st()); p = h['aud'][0]; assert (h['kind'], h['version']) == ('other', 'B002V0KBTW') and not any(p[f] for f in ('asin', 'isbn', 'runtime_length_min', 'rating', 'publisher_name', 'release_date', 'copyright'))
    y = G.years(b, h, None); v, src = G.want(A, S, b, h, None, y, st()); assert not {'asin', 'isbn', 'publisher', 'publishedYear'} & set(v) and y == {}
    assert v['title'] == "The Hitchhiker's Guide to the Galaxy: The Secondary Phase" and v['series'] == [{'name': "Hitchhiker's Guide (radio plays)", 'sequence': '2'}] and v['narrators'] == SIX and v['genres'] and 'Audiobook' not in v['genres']
    d = A._plain_text(v['description']); assert d.startswith('Stranded on Prehistoric Earth') and d.endswith('BBC Radio 4 episodes.') and not any(x in d.lower() for x in ('remaster', 'bonus', 'interview', 'theme tune'))
    assert G.rating(h['aud']) == {} and G.cover_of(h) == P['img']


def test_the_subtitle_and_the_cover_of_the_other_version(sd, monkeypatch):
    sd({KEY: V}); q = lambda s: G.version3374(A, facts(), st({**P, 'subtitle': s}))['aud'][0]['subtitle']; assert q('Remastered Edition') is None and q('Fit the Seventh to Fit the Twelfth') == 'Fit the Seventh to Fit the Twelfth'
    h = G.version3374(A, facts(), st()); put = []; monkeypatch.setattr(A, 'abs_set_cover', lambda *a, **k: put.append(a[3]) or True); monkeypatch.setattr(A, 'MANUAL_FIELDS', {}); monkeypatch.setattr(A, 'cover_undone', lambda k: False); monkeypatch.setattr(G.HC2620, 'chosen', lambda *a: False)
    assert G.put_cover(A, None, 'x', 'g_x', facts(), {'media': {'coverPath': '/c.jpg'}}, h, {}, set()) == '' and not put
    e = {}; assert G.put_cover(A, None, 'x', 'g_x', facts(), {'media': {'coverPath': ''}}, h, e, set()) == 'no cover' and put == [P['img']] and e['cover'] == P['img']


def test_no_chapters_of_the_other_recording(sd, monkeypatch):
    sd({KEY: V}); b = facts(); monkeypatch.setattr(A, 'audible_chapters', lambda *a: pytest.fail('asked')); monkeypatch.setattr(A, 'MATCH_CHAPTERS', True)
    assert G.chapters(A, 'x', 'g_x', b, {'media': {'duration': 10423.6, 'chapters': []}}, G.version3374(A, b, st()), {}, set(), '', 1.7e9) == ''


@pytest.mark.parametrize('kw', [{'narrators': ['Douglas Adams', 'Peter Jones']}, {'narrators': ['Full Cast']}, {'narrators': ['Peter Jones']}, {'narrators': None}, {'narrators_from': 'audible'}, {'narrators_from': None}, {'basis': ['text']}, {'basis': None}])
def test_readers_only_when_proven(sd, kw):
    sd({KEY: {**V, **kw}}); h = G.version3374(A, facts(), st()); assert h and h['aud'][0]['narrators'] == []


@pytest.mark.parametrize('kw', [{'kind': 'edition'}, {'kind': 'unmatched'}, {'asin': 'B002V0KBTW'}, {'data_of': None}, {'data_of': '../x'}, {'duration': 13800}, {'duration': None}, {'duration': 'x'}])
def test_other_verdicts_say_nothing(sd, kw): sd({KEY: {**V, **kw}}); assert G.version3374(A, facts(), st()) is None


def test_the_item_id_first_the_folder_second(sd):
    f = lambda d: (sd(d), G.verdict3374(A, facts()).get('time'))[1]
    assert f({'graphic_audio/old name': V}) == V['time'] and f({KEY: {**V, 'item_id': None}}) == V['time'] and f({KEY: {k: v for k, v in V.items() if k != 'item_id'}}) == V['time']
    assert f({'a': {**V, 'duration': 99, 'time': 'old'}, 'b': V}) == V['time']  # two entries of one item: the one about this file
    assert f({KEY: {**V, 'item_id': 'x2'}}) is None and f({KEY: {**V, 'item_id': 'x2'}, 'graphic_audio/old name': {**V, 'time': 'T'}}) == 'T' and f({'graphic_audio/old name': {**V, 'item_id': None}}) is None


def test_a_hard_contradiction(sd):
    sd({KEY: V}); assert G.version3374(A, facts(), st({**P, 'authors': [{'name': 'Eoin Colfer'}]})) is None and G.version3374(A, facts(), st({**P, 'title': 'The Quandary Phase'})) is None
    assert G.version3374(A, facts(dur=13800), st()) is None and G.version3374(A, facts(dur=10419.8 + 11), st()) is None and G.version3374(A, facts(dur=10419.8 + 10), st())  # the file was replaced


@pytest.mark.parametrize('raw', [None, '', '{"graphic_audio/', '[]', 'null', '{"%s": 3}' % KEY.replace('"', '')])
def test_a_broken_file_of_the_other_program(sd, tmp_path, raw):
    if raw is not None: sd(raw=raw)
    assert G.version3374(A, facts(), st()) is None and [x.name for x in tmp_path.iterdir()] == ([G.VERDICTS3374] if raw is not None else [])  # never copied, renamed or written


def test_looked_at_when_the_verdict_comes():
    b = {'size': [1, 1, 'x']}; e = {'size': b['size'], 'kind': 'none', 'rules': G.RULES2264, 't': 1000}; d = lambda e_, s: G.due(e_, b, 1001, 30, s)
    assert not d(e, '') and d(e, 'T1') and not d({**e, 'vt': 'T1'}, 'T1') and d({**e, 'vt': 'T1'}, 'T2') and not d({**e, 'vt': 'T1'}, '')
    o = {**e, 'kind': 'other', 'vals': G.VALUES2545, 'vt': 'T1'}; assert d({**o, 'hit': {'version': 'B1'}}, 'T2') and not d({**o, 'hit': {}}, 'T2')


@pytest.mark.parametrize('t,left', [('<p>Bruce hunts the Joker through a long night. He gives an interview to Vicki Vale. The city holds its breath until the very last bell has rung.</p>', 3), ('<p>Bruce hunts the Joker through a long and very cold night in the city. The city holds its breath until the last bell has rung. Includes a bonus chapter.</p>', 2),
                                    ('<p>Digitally remastered.</p><p>Short.</p>', 0),
                                    ('<p>Rincewind falls off the edge of the disc and has an extra day to live in an exclusive club. He is introduced by his uncle, and this very set of thieves is after a collection of coins.</p>', 2), ('', 0), (None, 0)])
def test_sentences(t, left): assert len([x for x in A._plain_text(G.play_text3374(t)).split('.') if x.strip()]) == left


def test_the_reason():
    s = st(); assert G.reason3375(A, facts(asin='B002V0KBTW'), s) == 'its ASIN B002V0KBTW has 230 min at Audible, the file 174' and G.reason3375(A, facts(), s) == '' and G.reason3375(A, facts(asin='B002V0KBTW', dur=13800), s) == ''
    x = facts(asin='B002V0KBTW'); x['authors'] = ['Ann Moon']; assert 'Douglas Adams' in G.reason3375(A, x, s)


def test_the_shelf_of_the_form_does_not_stand_beside_a_genre(sd):
    """'Drama & Plays' of the other version: none of the five other phases has 'Drama'. Alone it stays, and a product proved by itself keeps it ('Arabian Nights: Volume 1')."""
    sd({KEY: V}); b = facts(); play = {'ladder': [{'name': 'Literature & Fiction'}, {'name': 'Drama & Plays'}]}; q = {**P, 'category_ladders': [play, *P['category_ladders']]}
    def got(p, own=False): h = G.version3374(A, b, st(p)); h = {**h, 'aud': [p]} if own else h; own and h.pop('version'); return G.want(A, S, b, h, None, {}, st(p))[0]['genres']
    assert got(q) == got(P) and 'Science Fiction' in got(q) and 'Drama' in got(q, True) and got({**P, 'category_ladders': [play]}) == ['Drama']


def test_how_far_two_programs_may_measure_one_file(sd):
    """5 s for a short file, 0.1 % for a long one, both ways."""
    f = lambda had, dur: bool(sd({KEY: {**V, 'duration': had}}) and G.version3374(A, facts(dur=dur), st()))
    assert f(1200, 1204.9) and f(1200, 1195.1) and not f(1200, 1206) and not f(1200, 1194) and f(36000, 36035) and not f(36000, 36040) and not f(36000, 35960)
