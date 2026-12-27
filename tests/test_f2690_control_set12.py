"""F2690 - F2697: the faults of control set 12."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pytest
import abs_ratings as A, ebook_meta as E, final_check as F, graphic_audio as G
E.A = A


def src(by, t, ser=(), sub='', au=('Some One',), **x): return {'by': by, 't': t, 'sub': sub, 'au': list(au), 'ser': list(ser), **x}
def ask(t='', ser=(), out=(), raw=None, folder=None, sub='', au=('Some One',), lang='english', **x):
    b = F.Book(key='l_i', lang=lang, t=t, sub=sub, au=list(au), ser=list(ser), out=list(out), folder=folder or {}, raw={'title': t, 'subtitle': sub, 'authors': list(au), 'series': list(ser), **(raw or {})}, **x)
    done, doubt = F.look(b); return {f: v for _, f, _, v, _ in done}, {r for r, _, _ in doubt}


CATS = 'The Cat Who...: Could Read Backwards; Ate Danish Modern; Turned On and Off'
AD = 'Diese Insel ist ein Traum. Und dein tödliches Verhängnis'
OUTLINE = 'An Outline of Interpretive Sociology'
SCALE = 'The Universal Laws of Growth, Innovation, Sustainability, and the Pace of Life in Organisms, Cities, Economies, and Companies'


def test_a_set_is_not_its_first_novel():
    hc = src('hardcover', 'The Cat Who Could Read Backwards', [('The Cat Who...', '1')], volumes=29)
    assert ask('The Cat Who Could Read Backwards', raw={'title': CATS, 'series': [('The Cat Who...', '')]}, out=[hc])[0] == {'title': 'The Cat Who...', 'subtitle': CATS.split(': ')[1], 'series': [('The Cat Who...', '')]}
    assert ask('The Cat Who Could Read Backwards', ser=[('The Cat Who...', '1')], out=[hc])[0] == {}


def test_a_series_called_like_its_first_volume():
    hc = lambda n, no='1': [src('hardcover', 'Fallen', [('Fallen', no)], volumes=n)]; raw = {'series': [('Fallen', '')]}
    assert ask('Fallen', raw=raw, out=hc(5))[0] == {'series': [('Fallen', '1')]} and ask('Fallen', raw=raw, out=hc(5, ''))[0] == {'series': [('Fallen', '')]}
    assert ask('Fallen', raw=raw, out=hc(2))[0] == {} and ask('Fallen', raw=raw)[0] == {} and ask('Fallen', out=hc(5))[0] == {}   # a single novel; the import had none
    assert ask('Fallen', raw=raw, out=hc(5), held=lambda n, q: [('Torment', 'english')])[0] == {'series': [('Fallen', '')]}


def test_a_number_twice():
    s = [('Virgin River', '1-4')]; assert ask('Virgin River Books 1-4 1-4', s, [src('hardcover', 'Virgin River Books 1-4', s)])[0] == {'title': 'Virgin River Books 1-4'}
    assert ask('Catch 22 22')[0] == {} and ask('Apollo 13', out=[src('hardcover', 'Apollo')])[0] == {}


def test_the_line_below_the_title_is_a_series():
    f = lambda sub, t='Mord unterm Reetdach', lang='german', ser=(), **x: ask(t, lang=lang, out=[src('audible', t, ser, sub)], **x)
    assert f('Kristan Dennermann 1')[0] == {'series': [('Kristan Dennermann', '1')]} and f('Das Rad der Zeit 07')[0] == {'series': [('Das Rad der Zeit', '7')]}
    assert f('kommissar wallner 8')[0] == {} and all(f(x)[0] == {} for x in ('Staffel 1', 'Band 2', 'Ein Miss-Fortune-Krimi 8', 'Hörspiel 34', 'Midnight Breed Novelle 3', 'Bonuskapitel zwischen Band 4 und 5', 'Das Geheimnis von Wolke 24'))
    assert f('The Old Testament 19', lang='english')[0] == {} and f('Tafiti 22', ser=[('Tafiti', '')])[0] == {} and f('Theoretische Philosophie 6', genres=['Philosophy'])[0] == {}
    assert f('Kristan Dennermann 1', held=lambda n, q: [('Ein anderer Mord', 'german')]) == ({}, {'F2693'}) and f('Kristan Dennermann 1', folder={'t': 'Mord unterm Reetdach', 'no': '02'}) == ({}, {'F2693'})
    assert f('kristan dennermann 1', known=lambda n: 'Kristan Dennermann')[0] == {}


def test_sentences_of_the_cover():
    f = lambda t, g=('Thriller',): ask(t, lang='german', genres=list(g))[0]
    assert f('Die Touristin. ' + AD) == {'title': 'Die Touristin', 'subtitle': AD} and f('Der Plan – Zwei Frauen. Ein Ziel. Ein gefährliches Spiel')['title'] == 'Der Plan'
    for t in ('Digital. Kriminell. Menschlich.', 'Mach. Nicht. Auf.', 'Verschieben Sie die Arbeit - mein Sohn hat Geburtstag! Von Eltern und Kids', 'Die Olchis. Das Hörspiel. Folge 2', 'Der Mann. Die Frau. Und das Meer'): assert f(t) == {}
    assert f('Die Touristin. ' + AD, ['Travel']) == {}


def test_a_real_subtitle_is_not_lost():
    f = lambda t, out=(), raw=None, **x: ask(t, out=out, raw=raw, **{'ebook': True, **x})[0]; both = lambda t, s: [src('hardcover', f'{t}: {s}', sub=s)]
    assert f('Economy and Society', both('Economy and Society', OUTLINE)) == {'subtitle': OUTLINE} and f('Scale', both('Scale', SCALE)) == {'subtitle': SCALE}
    assert f('Streams in the Desert', [src('hardcover', 'Streams in the Desert')], {'title': 'Streams in the Desert- 366 Daily Devotional Readings'}) == {'subtitle': '366 Daily Devotional Readings'}
    war = [src('hardcover', 'Empire of Blue Water', sub="Captain Morgan's Great Pirate Army")]; assert f('Empire of Blue Water', war, genres=['History', 'True Crime']) == {'subtitle': "Captain Morgan's Great Pirate Army"} and f('Empire of Blue Water', war) == {}
    # a novel, a label, an advert, another edition's line, a series, an audiobook, a line taken off before
    assert f('Good Omens', both('Good Omens', 'The Nice and Accurate Prophecies of Agnes Nutter'), genres=['Fantasy']) == {} and f('Threshold', both('Threshold', 'Stories from the World of Cradle')) == {} and f('Mythos', both('Mythos', 'Now a Major Motion Picture')) == {}
    assert f('Scale', [*both('Scale', SCALE), src('audible', 'Scale', sub='A Different Line of Another Edition')]) == {} and f('Scale', both('Scale', SCALE), ser=[('Big Ideas', '1')]) == {} and f('Scale', both('Scale', SCALE), ebook=False) == {} and f('Scale', both('Scale', SCALE), refused=lambda l: True) == {}
    assert f('Jonah', [src('audible', 'Jonah', sub='Der König der purpurnen Stadt 2')], lang='german', genres=['History']) == {}


def test_the_hit_on_our_own_isbn(monkeypatch):
    b = lambda t, **x: {'id': 1, 'title': t, 'contributions': [{'contribution': None, 'author': {'name': 'Jonathan Franklin'}}], 'ratings_count': 3, **x}; f = lambda ours, t, author='Jonathan Franklin', s=(), **x: A.hc_acceptable([ours], [author], b(t, **x), 0.6, list(s))[0]
    assert f('438 Days', '438 Days: An Extraordinary True Story of Survival at Sea') and f('Stiff', 'Stiff: The Curious Lives of Human Cadavers')
    assert not f('438 Days', '438 Days: An Extraordinary True Story of Survival at Sea', 'Mary Roach')


def test_a_franchise_in_brackets():
    w = dict(known=lambda n: 'World of Warcraft' if F.key(n) == 'worldwarcraft' else '', shelf=lambda n: 29, writers=lambda n: 6); t = 'Blood Ties (World of Warcraft: Midnight)'
    assert ask(t, **w)[0] == {'title': 'Blood Ties', 'series': [('World of Warcraft', '')]} and ask(t, ser=[('World of Warcraft', '20')], **w)[0] == {'title': 'Blood Ties'}
    assert ask(t, **{**w, 'writers': lambda n: 1})[0] == {} and ask(t, **{**w, 'writers': lambda n: 1, 'writes': lambda n, a: True})[0]['title'] == 'Blood Ties' and ask(t)[0] == {}
    assert ask('Dante (Warhammer 40,000: Blood Angels)', brand=lambda n: n == 'Warhammer 40,000')[0] == {'title': 'Dante'} and ask('The Shining Blade (World of Warcraft: Traveler, Book 3)', **w)[0].get('series') is None and ask('Dante (Star Wars)', line=lambda n: True, brand=lambda n: n == 'Star Wars')[0] == {'title': 'Dante'}
    for x in ('We Are Legion (We Are Bob)', 'The Wandering Inn (Rewrite)', 'Borrego Vista (Part One)'): assert ask(x, known=lambda n: n if 'Part' in n else '', shelf=lambda n: 9, writers=lambda n: 9)[0] == {}


def test_the_places_of_the_works_in_a_set():
    p = {'Dragonflight': {'1'}, 'Dragonquest': {'2'}, 'Dragonsong': {'3'}}; f = lambda t, q: ask(t, [('Pern', q)], raw={'series': [('Pern (Chronological Order)', q)]}, out=[src('hardcover', t, [('Pern (Chronological Order)', q)])], places=lambda n, x: p.get(x, set()))[0]
    assert f('Dragonflight / Dragonquest', '16-17') == {'series': [('Pern', '1-2')]} and f('Dragonflight / Dragonquest', '1-2') == {}
    assert f('Dragonflight / Dragonsong', '16-17') == {} and f('Dragonflight / Moreta', '16-17') == {}


def test_a_title_with_its_series_is_no_set():
    p = {'Artemis Fowl': {'1'}, 'The Arctic Incident': {'2'}}
    for q in ('2', ''): assert ask('Artemis Fowl and the Arctic Incident', [('Artemis Fowl', q)], out=[src('audible', 'Artemis Fowl and the Arctic Incident', [('Artemis Fowl', q)])], places=lambda n, x: p.get(x[0].upper() + x[1:] if x[0] != 't' else 'The Arctic Incident', set()))[0] == {}


def test_the_series_in_brackets_behind_the_subtitle():
    t, s = 'The Gorgon Incident and Other Stories', 'A Mage Errant Anthology'; hc = [src('hardcover', f'{t}: {s}', [('Mage Errant', '')], s)]
    assert ask(t, sub=s + ' (Mage Errant)', out=hc)[0] == {'subtitle': s, 'series': [('Mage Errant', '')]} and ask(t, sub='A Tale (of Sorts)', out=hc)[0].get('series') is None


def test_the_note_behind_a_name():
    assert ask('Die Philosophie des Kochens', au=['Stevan Paul (Hg.)'])[0] == {'authors': ['Stevan Paul']} and ask('T', au=['Avi (Author)'])[0].get('authors') is None and ask('T', au=['Pirateaba', 'Shane (Shan) Lee'])[0].get('authors') is None


def test_the_volume_of_a_series_with_brackets_in_its_name():
    f = lambda s: A.part1151({'title': 'Doctor Who: The Twelfth Doctor, Vol. 6: Sonic Boom'}, ['Doctor Who'], [(s, '6')], '', '/b/Robbie Morrison/X/Doctor Who', 'English')
    assert f('Doctor Who: The Twelfth Doctor (Titan Comics)') == '' and f('Doctor Who: The Tenth Doctor (Titan Comics)')


def test_the_book_behind_the_number_of_the_source():
    f = lambda q, t='Doctor Who': ask(t, [('Doctor Who: The Twelfth Doctor (Titan Comics)', q)], out=[src('hardcover', 'Doctor Who: The Twelfth Doctor, Vol. 6: Sonic Boom', [('Doctor Who: The Twelfth Doctor (Titan Comics)', '6')], 'The Twelfth Doctor, Vol. 6: Sonic Boom')])[0].get('title')
    assert f('6') == 'Sonic Boom' and f('5') != 'Sonic Boom' and f('6', 'Sonic Boom') is None


def test_the_own_row_in_brackets():
    f = lambda t, q='5': ask(t, [('Heroes of Olympus', q)])[0].get('title')
    assert all(f(f'The Blood of Olympus ({x})') == 'The Blood of Olympus' for x in ('Heroes of Olympus Book 5', 'Heroes of Olympus, Book Five', 'The Heroes of Olympus', 'Heroes of Olympus #5'))
    assert f('The Blood of Olympus (Heroes of Olympus Book 4)') is None and f('The Blood of Olympus (Heroes of Camp)') is None and f('The Blood of Olympus (Heroes of Olympus Companion)') is None


def test_the_end_of_the_title():
    assert ask('The Foundling', sub='And Other Tales of Prydain', out=[src('audible', 'The Foundling', (), 'And Other Tales of Prydain')])[0] == {'title': 'The Foundling and Other Tales of Prydain', 'subtitle': ''}
    assert ask('The Foundling and Other Tales of Prydain', out=[src('audible', 'The Foundling', (), 'And Other Tales of Prydain')])[0] == {}   # not back again
    for s in ('And Other Cosmic Quandaries', 'And Other True Tales of Madness, Love, and the History of the World', 'Or the Necessity of Violence'): assert ask('X Y', sub=s)[0] == {}


def test_a_list_cut_in_the_middle():
    cut = 'The Brothers Karamazov, Moby Dick, The Call of the Wild, The'; whole = 'The Brothers Karamazov, Moby Dick, The Call of the Wild, The Castle, Emma'
    assert ask('Classics', sub=cut)[0] == {'subtitle': 'The Brothers Karamazov, Moby Dick, The Call of the Wild'} and ask('Classics', sub=cut, out=[src('hardcover', 'Classics', (), whole)])[0] == {'subtitle': whole} and ask('Classics', sub=whole)[0] == {}
    assert ask('Fokus', sub='Techniken und Strategien für mehr Zeit (arbeiten, denken,')[0] == {'subtitle': 'Techniken und Strategien für mehr Zeit'}


def test_a_doubled_word_in_a_name():
    here = lambda n: n == 'Fyodor Dostoyevsky'
    assert ask('T', au=['Fyodor Fyodor Dostoyevsky', 'Leo Tolstoy'], people=here)[0] == {'authors': ['Fyodor Dostoyevsky', 'Leo Tolstoy']}
    for a in ('Asato Asato', 'Boutros Boutros-Ghali', 'Ford Madox Ford', 'Yuen Yuen Ang', 'Edwin Abbott Abbott'): assert ask('T', au=[a], people=here)[0] == {}


def test_a_writer_at_wikidata(monkeypatch):
    kept, hit = {}, {'Fyodor Dostoyevsky': [{'label': 'Fyodor Dostoevsky', 'match': {'text': 'Fyodor Dostoyevsky'}, 'description': 'Russian novelist (1821-1881)'}], 'Edwin Abbott Abbott': [{'label': 'Edwin Abbott Abbott', 'description': 'British theologian and author'}], 'Edwin Abbott': [{'label': 'Edwin Abbott', 'description': 'author'}]}
    monkeypatch.setattr(A, 'rw_json', lambda p, *v, **x: kept.update(v[0]) if v else dict(kept)); monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(G, 'fetch', lambda a, u, params: __import__('json').dumps({'search': hit.get(params['search'], [])}))
    w = lambda n: F.writer_known(A, n); f = lambda a: ask('T', au=[a, 'Leo Tolstoy'], writer=w)[0].get('authors')
    assert f('Fyodor Fyodor Dostoyevsky') == ['Fyodor Dostoyevsky', 'Leo Tolstoy'] and f('Edwin Abbott Abbott') is None and f('Jay Jay French') is None
    monkeypatch.setattr(G, 'fetch', lambda *a, **x: (_ for _ in ()).throw(G.Outage('away'))); assert w('Somebody Somebody Else') is None and w('Fyodor Dostoyevsky')


def test_the_artist_among_the_authors():
    au = ['Cassandra Clare', 'Cliff Nielsen']; one = [{F.words('Cassandra Clare')}] * 3
    f = lambda **x: ask('City of Ash', [('The Mortal Instruments', '1-3')], au=x.pop('au', au), **{'cast': lambda n: one, 'draws': lambda n: True, **x})[0].get('authors')
    assert f() == ['Cassandra Clare'] and f(au=au[::-1]) == ['Cassandra Clare']
    assert f(draws=lambda n: None) is None and f(draws=lambda n: False) is None and f(cast=lambda n: one[:1]) is None and f(cast=lambda n: [*one, {F.words(a) for a in au}]) is None and f(people=lambda n: 1) is None and f(folder={'au': 'Cliff Nielsen'}) is None


def test_who_is_known_as_an_artist(monkeypatch):
    roles = {'1': [('Sal Murdocca', 'Illustrator')], '2': [('Neil Gaiman', 'Introduction')], '3': [('Shaun Tan', 'Illustrator')], '4': [('Shaun Tan', 'Author')], '5': [('Chris Riddell', 'Illustrator')], '6': [('Nobody Known', 'Illustrator')]}; asked = []; wiki = {'Sal Murdocca': ['American illustrator'], 'Chris Riddell': ['British illustrator and writer'], 'Nobody Known': [], 'Tove Hill': ['Finnish artist and cartoonist']}
    def artist(a, st, n):
        asked.append(n)
        if n not in wiki: return None
        d = st['people'][G.name(n)] = wiki[n]; return any(G.RE_ART.search(x) for x in d) and not any(G.RE_PEN.search(x) for x in d)
    monkeypatch.setattr(A, 'hc_facts', lambda k: {'id': k}); monkeypatch.setattr(E, 'kept_roles1351', lambda i: ((), roles.get(i, []))); monkeypatch.setattr(A, 'rw_json', lambda *a, **x: {})
    monkeypatch.setattr(G, 'artist', artist); at = {('keys',): [*roles, '9']}; f = lambda n: F.drawer(A, E, '9', n, at)
    assert not f('Neil Gaiman') and not f('Shaun Tan') and asked == [] and f('Cliff Nielsen') is None and asked == ['Cliff Nielsen'] and f('Sal Murdocca') and f('Nobody Known')
    assert f('Chris Riddell') is False and f('Tove Hill') is False   # review 2026-12-27: he drew the other books here and writes, too


def test_an_oral_history():
    s = 'An Oral History'; assert ask('Die Hard', out=[src('hardcover', f'Die Hard: {s}', (), s)], ebook=True)[0] == {'subtitle': s} and ask('Die Hard', out=[src('hardcover', 'Die Hard: The Last Stand', (), 'The Last Stand')], ebook=True)[0] == {}


def test_the_stub_beside_the_book():
    import first_credits as C
    d = lambda t, n, a='James Kerr': {'title': t, 'users_count': n, 'author_names': [a]}; m = lambda a, b: a[0] in b
    f = lambda *ds: (C.filled2732(ds[0], [(1, x) for x in ds], ['Legacy'], lambda x: x['author_names'], m) or {}).get('users_count'); full = 'Legacy: What the All Blacks Can Teach Us'
    assert f(d('Legacy', 5), d(full, 58)) == 58 and f(d('Legacy', 5), d(full, 20)) is None and f(d('Legacy', 40), d(full, 900)) is None and f(d('Legacy', 5), d(full, 58, 'Greg Bear')) is None and f(d('Legacy', 5), d('Legacy: A Study Guide for All', 58)) is None


def test_the_order_the_listing_shows(monkeypatch):
    got = []; monkeypatch.setattr(A, 'abs_author_order', lambda iid, k, t, cur, new, s, firm=False: got.append((cur, new, firm)) or True); monkeypatch.setattr(A, 'journal_last', lambda *a: None); monkeypatch.setattr(A, 'DRY_RUN', False); au = ['Martha Carr', 'Michael Anderle']
    go = lambda seen, e, own=au, new=(), locks=(), age=9: G.relinked2701(A, E, {'id': 'i', 'addedAt': (1000 - age) * 86400000, 'media': {'metadata': {'authorName': seen}}}, 'l_i', {'title': 'T'}, {'authors': [{'name': a} for a in own]}, {'authors': au}, new, locks, e, 1000 * 86400)
    e = {}; assert go('Michael Anderle, Martha Carr', e) and e == {'links': au} and got == [(au[::-1], au, True)] and not go('Michael Anderle, Martha Carr', e)
    assert not go('Martha Carr, Michael Anderle', {}) and go('Martha Carr, Michael Anderle', {}, age=1) and not go('Michael Anderle, Martha Carr', {}, own=au[::-1]) and not go('Michael Anderle, Martha Carr', {}, locks={'lock_authors'}) and not go('Martha Carr', {})


def test_no_language_in_the_file(monkeypatch):
    got = []; monkeypatch.setattr(E, 'audible_genres825', lambda t, a, lang, *x: got.append((t, lang)) or ([], True)); monkeypatch.setattr(A, 'hc_facts', lambda k: {}); monkeypatch.setattr(E, 'due2430', lambda *a: False); monkeypatch.setattr(E, 'due2444', lambda *a: False); monkeypatch.setattr(A, 'library_fiction756', lambda l: False)
    it = lambda t, lang=None: ('l', {'id': t[:3], 'path': '/b/A/' + t, 'media': {'metadata': {'title': t, 'authorName': 'Daniel Siegel', 'language': lang}}}); st = lambda b: {b[1]['id']: {'sv': E.SERIES_VERSION732}}
    for b in (it('Achtsame Kommunikation mit Kindern'), it('Patriot'), it('Scale of Things', 'English')): E.genre_audible825([b], st(b), set(), True, {})
    assert got == [('Achtsame Kommunikation mit Kindern', 'german'), ('Scale of Things', 'english')]


def test_a_drama_in_space():
    q = "<p>Former child queen Elida was driven from her throne and forced to wander the galaxy. She must return to her former kingdom.</p>"
    assert G.space2697(['Fantasy', 'Epic Fantasy'], q) == ['Science Fiction'] and G.space2697(['Fantasy', 'Humorous'], q) == ['Science Fiction', 'Humorous']
    assert G.space2697(['Fantasy'], q + ' The last dragon wakes.') is None and G.space2697(['Fantasy'], 'The best fairy tale in the galaxy.') is None and G.space2697(['Fantasy', 'Science Fiction'], q) is None and G.space2697(['Thriller'], q) is None


def test_merged_with_f2719_and_f2718():
    # pkg289: the rules of both packages on one book, and nothing is left for a second look
    def settled(**d):
        for i in range(3):
            c = {f: v for _, f, _, v, _ in F.look(F.Book(**d))[0]}
            if not c: return d['t'], d.get('sub', ''), d['ser'], i
            d.update({{'title': 't', 'subtitle': 'sub', 'series': 'ser', 'authors': 'au'}[f]: v for f, v in c.items()})
    o = lambda t: [{'by': 'hardcover', 't': t, 'sub': '', 'au': ['A B'], 'ser': [('Hillen', '1')], 'volumes': 5}]
    for t in ('Hillen: Book 1', 'Hillen 1'): assert settled(t=t, au=['A B'], ser=[], raw={'title': t, 'series': [('Hillen', '1')]}, out=o(t))[:3] == ('Hillen', '', [('Hillen', '1')])
    assert settled(t='Hillen: Book 1', sub='And Other Stories', ser=[('Hillen', '1')], raw={}) == ('Hillen and Other Stories', '', [('Hillen', '1')], 1)
    w = dict(known=lambda n: n if n == 'World of Hills' else '', shelf=lambda n: 5, writers=lambda n: 3, world=lambda n: n == 'World of Hills')
    assert settled(t='Blood Ties (World of Hills: Midnight)', sub='World of Hills: Midnight', ser=[], raw={}, **w) == ('Blood Ties', '', [('World of Hills', '')], 1)
    pl = {'Hillflight': {'1'}, 'Hillquest': {'2'}}
    for t in ('Hillflight / Hillquest', 'Hillquest / Hillflight'): assert settled(t=t, ser=[('Hern', '16-17')], raw={}, places=lambda n, x: pl.get(x, set()))[2:] == ([('Hern', '1-2')], 1)


def test_the_end_of_the_title_is_not_cut_again():
    f = F.others_cut; assert f('The Hill of the Christmas Pudding and Other Stories', 'The Hill of the Christmas Pudding') and f('The Hill and Other Tales of Tarn', 'The Hill')
    assert not f('The Hill: Book 1', 'The Hill') and not f('The Hill', 'The Hill') and not f('The Hill and the Tarn', 'The Hill') and not f('The Hill and Other Tales', 'Hill') and not f('', '')


def test_a_bare_one_comes_back_with_volume_two():
    k = lambda t, n: {f: v for _, f, _, v, _ in F.look(F.Book(t=t, ser=[('Dead Hill', '1')], raw={'title': 'Dead Hill 1'}, out=[src('audible', 'Dead Hill 1', [('Dead Hill', '1')])], labelled=lambda _: n))[0]}
    assert k('Dead Hill 1', 0) == {'title': 'Dead Hill'} and k('Dead Hill', 1) == {'title': 'Dead Hill 1'} and k('Dead Hill', 0) == k('Dead Hill 1', 1) == {}
