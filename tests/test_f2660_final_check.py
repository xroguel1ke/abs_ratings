"""F2660 - F2678: the general questions to the finished book (final_check.py). The cases are the faults of the control sets 1 - 11."""
import json, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pytest
import abs_ratings as A, ebook_meta as E, final_check as F
E.A = A


def src(by, t, ser=(), sub='', au=('Some One',)): return {'by': by, 't': t, 'sub': sub, 'au': list(au), 'ser': list(ser)}
def ask(t='', ser=(), out=(), raw=None, folder=None, sub='', au=('Some One',), lang='english', **x):
    b = F.Book(key='l_i', lang=lang, t=t, sub=sub, au=list(au), ser=list(ser), out=list(out), folder=folder or {}, raw={'title': t, 'subtitle': sub, 'authors': list(au), 'series': list(ser), **(raw or {})}, **x)
    done, doubt = F.look(b); return {f: v for _, f, _, v, _ in done}, {r for r, _, _ in doubt}, {r for r, *_ in done}


GOOD = [
    # the coordinator's list of control set 11
    (dict(t='Lord of Shadows', sub='The Dark Artifices, Book 2 (A Shadowhunter Novel)', ser=[('The Dark Artifices', '2')], out=[src('audible', 'Lord of Shadows', [('The Dark Artifices', '2')], 'The Dark Artifices, Book 2 (A Shadowhunter Novel)')]), 'F2664', {'subtitle': ''}),
    (dict(t='Auf Probe: Sondereinheit Themis', lang='german', out=[src('audible', 'Auf Probe', [('Sondereinheit Themis', '1')], 'Sondereinheit Themis 1')], raw={'title': 'Sondereinheit Themis 1: Auf Probe'}), 'F2667', {'title': 'Auf Probe', 'series': [('Sondereinheit Themis', '1')]}),
    (dict(t='Wir sind verschollen', lang='german', ser=[('Bobiverse', '')], raw={'series': [('Bobiverse', '5')]}, out=[src('hardcover', 'Wir sind verschollen', [('Bobiverse', '5')])], held=lambda n, q: [('Not Till We Are Lost', 'english')]), 'F2665', {'series': [('Bobiverse', '5')]}),
    (dict(t='The World as Will and Representation', raw={'title': 'The World as Will and Representation, Vol. 2'}, out=[src('hardcover', 'The World as Will and Representation, Vol. 2')]), 'F2666', {'title': 'The World as Will and Representation, Vol. 2'}),
    (dict(t='The Complete Novels of Jane Austen: Volume 2: Sense and Sensibility/Persuasion/Lady Susan', folder={'t': 'The Complete Novels of Jane Austen'}), 'F2662', {'title': 'The Complete Novels of Jane Austen', 'subtitle': 'Volume 2: Sense and Sensibility/Persuasion/Lady Susan'}),
    (dict(t="Hell's Angels", sub='Medo e Delírio Sobre Duas Rodas'), 'F2663', {'subtitle': ''}),
    (dict(t='The Supernatural Companions', au=['Megan Linski', 'Alicia Rades', 'Hidden Legends'], ser=[('Hidden Legends Short Story Collection', '1')], out=[src('hardcover', 'The Supernatural Companions', au=['Megan Linski', 'Alicia Rades'])]), 'F2669', {'authors': ['Megan Linski', 'Alicia Rades']}),
    (dict(t='1900', au=['Lockwood Ingersoll'], out=[src('hardcover', '1900', au=['Ingersoll Lockwood'])], people=lambda n: 2 if n == 'Ingersoll Lockwood' else 0), 'F2670', {'authors': ['Ingersoll Lockwood']}),
    # the sets before
    (dict(t='Black Veil University', raw={'series': [('Black Veil University', '1')]}, folder={'t': 'Knight Ascending', 'no': '01', 'ser': 'Black Veil University'}), 'F2660', {'title': 'Knight Ascending', 'series': [('Black Veil University', '1')]}),
    (dict(t='The Molly Murphy Band 3', lang='german', ser=[('Molly Murphy', '3')], folder={'t': 'Mord am East River', 'no': '03', 'ser': 'Molly Murphy'}, out=[src('hardcover', 'Mord am East River', [('Molly Murphy', '3')])]), 'F2660', {'title': 'Mord am East River'}),
    (dict(t='Das Lied von Eis und Feuer 4', lang='german', ser=[('Das Lied von Eis und Feuer', '4')], out=[src('audible', 'Das Lied von Eis und Feuer 04', [('Das Lied von Eis und Feuer', '4')], 'Die Saat des goldenen Löwen -')]), 'F2660', {'title': 'Die Saat des goldenen Löwen'}),
    (dict(t='Nancy Drew 55', ser=[('Nancy Drew Mystery Stories', '55')], out=[src('hardcover', 'Nancy Drew 55: Mystery of Crocodile Island: Mystery of Crocodile Island', sub='Mystery of Crocodile Island: Mystery of Crocodile Island')]), 'F2660', {'title': 'Mystery of Crocodile Island'}),
    (dict(t='The Princess Diaries, Volume I', ser=[('The Princess Diaries', '1')], out=[src('audible', 'The Princess Diaries, Volume I: The Princess Diaries')]), 'F2660', {'title': 'The Princess Diaries'}),
    (dict(t='A Clash of Kings, Part 2: The Seed of the Golden Lion Series', out=[src('hardcover', 'A Clash of Kings, Part 2: The Seed of the Golden Lion')], folder={'t': 'A Clash of Kings, Part 2: The Seed of the Golden Lion'}), 'F2671', {'title': 'A Clash of Kings, Part 2: The Seed of the Golden Lion'}),
    (dict(t='Die Drachenbrut-Trilogie: Die Komplette Serie', lang='german', raw={'series': [('Drachenbrut-Trilogie (Dracwyn Teil 1) [German Edition]', '1-3')]}, folder={'t': 'Die Drachenbrut-Trilogie: Die Komplette Serie', 'no': '1-3', 'ser': 'Drachenbrut-Trilogie [German Edition]'}, out=[src('audible', 'Die Drachenbrut-Trilogie: Die Komplette Serie', [('Drachenbrut-Trilogie (Dracwyn Teil 1)', '1-3')])]), 'F2668', {'series': [('Drachenbrut-Trilogie', '1-3')]}),
    (dict(t='Worth Fighting For', ser=[('Meant to Be (Various)', '5')]), 'F2678', {'series': [('Meant to Be', '5')]}),
    (dict(t='The Keepsake', ser=[('Rizzoli & Isles', '7'), ('Rizzoli and Isles (abridged)', '7')]), 'F2678', {'series': [('Rizzoli & Isles', '7')]}),
    (dict(t='Hell Mode: Volume 7', ser=[('Hell Mode', '7')], out=[src('hardcover', 'Hell Mode, Vol. 7: The Hardcore Gamer Dominates', [('hell mode', '7')])]), 'F2660', {'subtitle': 'The Hardcore Gamer Dominates'}),
    (dict(t='Mord im Moor', lang='german', folder={'t': 'Mord im Moor', 'no': '06', 'ser': 'Hamish Macbeth'}, out=[src('hardcover', 'Mord im Moor', [('hamish macbeth', '6')])]), 'F2668', {'series': [('Hamish Macbeth', '6')]}),
    (dict(t='School of Greatness a Real-World Guide to Living Bigger', out=[src('hardcover', 'School of Greatness A Real-World Guide to Living Bigger', sub='A Real-World Guide to Living Bigger')]), 'F2662', {'title': 'School of Greatness', 'subtitle': 'A Real-World Guide to Living Bigger'}),
    (dict(t='Warrior Cats - Die neue Prophezeiung. Mitternacht', lang='german', ser=[('Warrior Cats - Die neue Prophezeiung', '1')], out=[src('audible', 'Warrior Cats - Die neue Prophezeiung. Mitternacht')]), 'F2671', {'title': 'Mitternacht'}),
    (dict(t='Katy and the Big Snow', sub='Book and Cassette', out=[src('hardcover', 'Katy and the Big Snow', sub='Book and Cassette')]), 'F2677', {'subtitle': ''}),
    (dict(t='An Kyle Achilles', raw={'title': ''}, out=[src('hardcover', 'Pushing Brilliance'), src('audible', 'Pushing Brilliance')], folder={'t': 'Pushing Brilliance'}), 'F2661', {'title': 'Pushing Brilliance'}),
    (dict(t='The Forest of Hands and Teeth, Vol. 1', ser=[('Forest of Hands and Teeth', '1')], out=[src('audible', 'The Forest of Hands and Teeth')], folder={'t': 'The Forest of Hands and Teeth'}), 'F2671', {'title': 'The Forest of Hands and Teeth'}),
    (dict(t='The the Gray Knight', ser=[('Frostborn', '1')], out=[src('hardcover', 'The Gray Knight')], folder={'t': 'The Gray Knight'}), 'F2671', {'title': 'The Gray Knight'}),
    (dict(t="Harry Potter and the Sorcerer's Stone, Book 1", ser=[('Wizarding World Collection', '1')]), 'F2671', {'title': "Harry Potter and the Sorcerer's Stone"}),
    (dict(t='Lover Unbound, The Black Dagger Brotherhood, Book 5', ser=[('The Black Dagger Brotherhood', '5')]), 'F2671', {'title': 'Lover Unbound'}),
    (dict(t='Silent Night tpt-5.5', ser=[('Lady Julia Grey', '5.5')], out=[src('hardcover', 'Silent Night')]), 'F2671', {'title': 'Silent Night'}),
    (dict(t='Mord im Moor', lang='german', raw={'series': [('Hamish Macbeth', '6')]}, out=[src('hardcover', 'Mord im Moor', [('Hamish Macbeth', '6')])]), 'F2668', {'series': [('Hamish Macbeth', '6')]}),
    (dict(t='Sturmland', lang='german', raw={'series': [('Die Sturmland-Saga', '1')]}, folder={'t': 'Sturmland', 'no': '01', 'ser': 'Die Sturmland-Saga'}, out=[src('audible', 'Sturmland', [('Die Sturmland-Saga', '1')])]), 'F2668', {'series': [('Die Sturmland-Saga', '1')]}),
    (dict(t='Evermore Academy: Winter', raw={'title': 'Evermore Academy: Winter (Evermore Academy Book 1)', 'series': [('Evermore Academy', '')]}, folder={'t': 'Evermore Academy: Winter', 'no': '01', 'ser': 'Evermore Academy'}), 'F2668', {'series': [('Evermore Academy', '1')]}),
    (dict(t='Death of a Dreamer', ser=[('Bowen Reihe', '4')], folder={'t': 'Death of a Dreamer', 'no': '03', 'ser': 'Molly Murphy'}, out=[src('hardcover', 'Death of a Dreamer', [('Molly Murphy', '3')])]), 'F2672', {'series': [('Molly Murphy', '3')]}),
    (dict(t='An Uninvited Ghost', ser=[('Haunted Guesthouse', '2'), ('A Haunted Guesthouse Mystery', '2')], out=[src('hardcover', 'An Uninvited Ghost', [('A Haunted Guesthouse Mystery', '2')])]), 'F2674', {'series': [('A Haunted Guesthouse Mystery', '2')]}),
    (dict(t='Artemis Fowl and the Arctic Incident', ser=[('Artemis Fowl', '1-2')], raw={'series': [('Artemis Fowl', '')]}, folder={'t': 'Artemis Fowl and the Arctic Incident', 'no': '02', 'ser': 'Artemis Fowl'}, out=[src('audible', 'Artemis Fowl and the Arctic Incident', [('Artemis Fowl', '2')])]), 'F2675', {'series': [('Artemis Fowl', '2')]}),
    (dict(t='Vampire Academy Box Set', ser=[('Vampire Academy', '1')], out=[src('hardcover', 'Vampire Academy Box Set', [('Vampire Academy', '1-4')])]), 'F2675', {'series': [('Vampire Academy', '1-4')]}),
    (dict(t="Saban's Go Go Power Rangers, Vol. 1", ser=[("Saban's Go Go Power Rangers", '')], out=[src('hardcover', "Saban's Go Go Power Rangers, Vol. 1")]), 'F2676', {'series': [("Saban's Go Go Power Rangers", '1')]}),
    (dict(t='Zickia-Alarm!', lang='german', sub='Bibi Blocksberg Hörbuch', ser=[('Bibi Blocksberg', '')]), 'F2664', {'subtitle': ''}),
    (dict(t='Portal', sub='A Portal Fantasy Adventure (The Lurran Chronicles, Book 6)', ser=[('The Lurran Chronicles', '6')]), 'F2664', {'subtitle': 'A Portal Fantasy Adventure'}),
    (dict(t='Frost und Mondlicht', lang='german', sub='Das Reich der sieben Höfe – Teil 4: A Court of Frost and Starlight', ser=[('Das Reich der sieben Höfe', '4')]), 'F2664', {'subtitle': ''}),
    (dict(t='Dubliners', sub='The Stories Complete and Unabridged'), 'F2677', {'subtitle': 'The Stories'}),
    (dict(t='Die Henkerin', lang='german', sub='Historischer Roman'), 'F2673', {'subtitle': ''}),
]


@pytest.mark.parametrize('book,rule,want', GOOD, ids=[f'{r}-{b["t"][:24]}' for b, r, _ in GOOD])
def test_a_fault_is_repaired(book, rule, want):
    got, _, rules = ask(**book); assert got == want and rule in rules


RIGHT = [  # right values a first version of a question changed, or could
    dict(t='Johannes Cabal the Detective', ser=[('Johannes Cabal', '2')], out=[src('hardcover', 'The Detective')], folder={'t': 'The Detective'}),
    dict(t='The Tropic of Serpents', ser=[('Memoirs by Lady Trent', '2')], out=[src('audible', 'Tropic of Serpents')], folder={'t': 'Tropic of Serpents'}),   # the article is part of the title
    dict(t='The Last Train to London', out=[src('hardcover', 'Last Train to London')], folder={'t': 'Last Train to London'}),
    dict(t='Genghis: Birth of an Empire', ser=[('Conqueror', '1')], out=[src('audible', 'Genghis', sub='Birth of an Empire')], begins=lambda t: True),
    dict(t='Overlord, Vol. 16', sub='The Half-Elf Demigod Part II', ser=[('Overlord', '16')], out=[src('hardcover', 'Overlord (Light Novel), Vol. 16: The Half-Elf Demigod Part II', [('Overlord', '16')])], folder={'t': 'Overlord, Vol. 16', 'no': '16', 'ser': 'Overlord'}),
    dict(t='Ascendance of a Bookworm: Part 5, Volume 12', ser=[('Ascendance of a Bookworm', '33')], folder={'t': 'Part 5 - Avatar of a Goddess Volume 12', 'no': '33', 'ser': 'Ascendance of a Bookworm'}, shelf=lambda n: 30),
    dict(t='Berserk of Gluttony, Vol. 4', ser=[('Berserk of Gluttony', '4')], out=[src('hardcover', 'Berserk of Gluttony (Light Novel), Vol. 4', [('Berserk of Gluttony', '4')])]),
    dict(t='The House Witch', sub='A Humorous Romantic Fantasy', ser=[('The House Witch', '1')], out=[src('audible', 'The House Witch: A Humorous Romantic Fantasy')], folder={'t': 'A Humorous Romantic Fantasy', 'no': '01', 'ser': 'The House Witch Series'}),
    dict(t='What If?', sub='Serious Scientific Answers', ser=[('What If?', '1')], out=[src('audible', 'What If? 10th Anniversary Edition', sub='Serious Scientific Answers')]),
    dict(t='Alcatraz Versus the Evil Librarians', ser=[('Alcatraz versus the Evil Librarians', '1')], folder={'t': 'Alcatraz Versus The Evil Librarians [Dramatized Adaptation]', 'no': '01', 'ser': 'Alcatraz versus the Evil Librarians'}),
    dict(t='The Eleventh Metal', ser=[('The Cosmere', '')], raw={'series': [('The Cosmere', '9')]}, folder={'t': 'The Eleventh Metal', 'no': '09', 'ser': 'The Cosmere'}),   # nobody outside has the number
    dict(t='Jack Ryan', raw={'series': [('Jack Ryan', '1')]}, out=[src('hardcover', 'Jack Ryan', [('Jack Ryan', '1')])]),   # a single novel has no series
    dict(t='Der Blutmacher', lang='german', sub='Dein Weg, ein guter Mensch zu sein'), dict(t='Das Spiel des Barden', lang='german', sub='Book One of The Seven Kennings'),
    dict(t='The Wandering Inn 3', sub='Flowers of Esthelm', ser=[('The Wandering Inn', '3')], out=[src('audible', 'The Wandering Inn 3', sub='Flowers of Esthelm')]), dict(t='Sonea', ser=[('Sonea', '1')], out=[src('audible', 'Sonea', sub='Die Hüterin')]),
    dict(t='A Thousand Splendid Suns', raw={'series': [('the kite runner collection', '2')]}, out=[src('hardcover', 'A Thousand Splendid Suns', [('the kite runner collection', '2')])]),   # nobody knows how it is written
    dict(t='Summary of Born a Crime Stories from a South African Childhood', out=[src('hardcover', 'Summary of Born a Crime Stories from a South African Childhood', sub='Born a Crime Stories from a South African Childhood')]),
    dict(t='Im Namen des Ordens. Die gesamte erste Staffel', lang='german', ser=[('Im Namen des Ordens', '1')]), dict(t='Alea Aquarius - Das Hörspiel. Folge 8: Freund oder Feind?', lang='german', ser=[('Alea Aquarius - Das Hörspiel', '8')]),
    dict(t='Hunting and Herbalism', ser=[('Hunting and Herbalism', '2')], out=[src('audible', 'Hunting and Herbalism: A Druid LitRPG', [('Hunting and Herbalism', '2')])]),
    dict(t='Foundation', ser=[('Foundation', '1')], out=[src('hardcover', 'Foundation', [('Foundation', '1-3')])]),
    dict(t='The Name of the Wind', au=['Patrick Rothfuss'], ser=[('Kingkiller', '1')], out=[src('audible', 'The Name of the Wind', [('Kingkiller', '1')], au=['Patrick Rothfuss'])]),
]


@pytest.mark.parametrize('book', RIGHT, ids=[b['t'][:28] for b in RIGHT])
def test_a_right_value_stays(book): assert ask(**book)[0] == {}


def test_nothing_is_guessed():
    got, doubt, _ = ask(t='An Kyle Achilles', folder={'t': 'Pushing Brilliance'}); assert got == {} and doubt == {'F2661'}
    got, doubt, _ = ask(t='Death of the Moor', raw={'series': [('Hamish', '6')]}, out=[src('hardcover', 'Death of the Moor', [('Hamish', '6')])], held=lambda n, q: [('Death of a Gossip', 'english')]); assert got == {} and doubt == {'F2668'}   # the place is taken
    assert ask(t='A Tale', au=['Jane Roe', 'Hidden Legends'], ser=[('Hidden Legends', '1')])[1] == {'F2669'}


def test_a_folder_that_names_the_file_or_the_edition():
    for t in ('Artemis Fowl Movie Tie-In Edition', 'mp3 128kbps retail', 'ヘルモード'): assert ask(t='Artemis Fowl', ser=[('Artemis Fowl', '2')], folder={'t': t, 'no': '02', 'ser': 'Artemis Fowl'})[0] == {}
    assert ask(t='Artemis Fowl', ser=[('Artemis Fowl', '2')], folder={'t': 'The Arctic Incident', 'no': '02', 'ser': 'Artemis Fowl'})[0] == {'title': 'The Arctic Incident'}


def test_one_series_in_two_spellings_is_known():
    for a, c in (('Green Town', 'GreenTown'), ('Novels of the Malazan Empire', 'A Novel of the Malazan Empire')):
        assert ask(t='Farewell Summer', ser=[(a, '2')], folder={'t': 'Farewell Summer', 'no': '02', 'ser': c}, out=[src('audible', 'Farewell Summer', [(c, '2')])]) == ({}, set(), set())


def test_one_table():
    rules = [r for r, *_ in F.QUESTIONS]; assert len(rules) == len(set(rules)) and all(callable(q[3]) and q[1] in F.FIELDS for q in F.QUESTIONS)
    b = F.Book(t='Hell', sub='Historischer Roman'); assert F.look(b, ('subtitle',)) == ([], [('F2673', 'subtitle', 'only a kind of book')])   # a closed field is only noted


@pytest.fixture
def lib(monkeypatch, tmp_path):
    """One audiobook in ABS with our journal; w['put'] = what was written."""
    w = {'put': [], 'm': {'title': 'Auf Probe', 'subtitle': 'Historischer Roman', 'authors': [{'name': 'Kerstin Rachfahl'}], 'series': [], 'language': 'German'}, 'tags': []}
    def item(): m = w['m']; return {'id': 'i', 'libraryId': 'l', 'path': '/b/Kerstin Rachfahl/Auf Probe', 'media': {'tags': w['tags'], 'metadata': {**m, 'authorName': ', '.join(x['name'] for x in m['authors']), 'seriesName': ', '.join(f"{s['name']} #{s['sequence']}" for s in m['series'])}}}
    class R:
        status_code, text, headers, content = 200, '', {}, b''
        def raise_for_status(s): pass
        def json(s): return item()
    class S:
        def patch(s, u, json=None, **k): w['put'].append(json['metadata']); w['m'].update(json['metadata']); return R()
        def get(s, u, **k): return R()
    monkeypatch.setattr(A, 'abs_session', S()); monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'CHANGES_FILE', str(tmp_path / 'changes.jsonl')); monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A, 'LIBRARY_IDS', ['l'])
    monkeypatch.setattr(A, 'brake922', lambda *a: False); monkeypatch.setattr(E, 'full', lambda i: item()); monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(A, 'MANUAL_FIELDS', {}); monkeypatch.setattr(A, 'OVERRIDES', {})
    monkeypatch.setattr(A, '_JOURNAL_LAST', {}); monkeypatch.setattr(A, '_UNDONE_VAL', {})
    for d in (F.FIRST, F.NO, F.HEARD, F.YOURS): d.clear()
    w['run'] = lambda **k: F.run(A, E, [('l', item())], False, st := {}, **k) or st; w['item'] = item
    w['journal'] = lambda **e: open(A.CHANGES_FILE, 'a').write(json.dumps({'run': 'r0', 'ts': '2026-12-20T10:00:00+00:00', 'item': 'i', 'key': 'l_i', 'dry_run': False, **e}) + '\n')
    yield w
    for d in (F.FIRST, F.NO, F.HEARD, F.YOURS): d.clear()


def test_the_write_and_no_way_back(lib):
    assert lib['run']() == {'final_check': 1} and lib['put'] == [{'subtitle': ''}] and lib['run']() == {} and len(lib['put']) == 1
    e = json.loads(open(A.CHANGES_FILE).read().splitlines()[-1]); assert (e['source'], e['field'], e['old']) == ('final_check2660', 'subtitle', 'Historischer Roman')
    m = lib['item']()['media']['metadata']
    A.abs_update('i', 'l_i', 'Auf Probe', {'subtitle': 'Historischer Roman'}, m, 'audible_subtitle'); assert len(lib['put']) == 1   # no other step brings it back ...
    A.abs_update('i', 'l_i', 'Auf Probe', {'subtitle': 'Historischer Roman'}, m, 'manual'); assert len(lib['put']) == 2 and lib['run']() == {} and len(lib['put']) == 2   # ... you do, and then it stays


def test_the_next_run_knows_it_from_the_journal(lib):
    lib['journal'](field='subtitle', old='Historischer Roman', new='', source='final_check2660'); A.journal_last('', 'title')
    assert F.refused2660(A, 'l_i', {'subtitle': 'Historischer Roman', 'title': 'x'}, 'audible_subtitle') == ['subtitle'] and F.refused2660(A, 'l_i', {'subtitle': 'Historischer Roman'}, 'review') == []


def test_the_number_beside_the_other_language(lib, monkeypatch):
    lib['m'].update(title='Wir sind verschollen', subtitle='', series=[{'name': 'Bobiverse', 'sequence': None}]); m = lib['item']()['media']['metadata']; monkeypatch.setattr(A, 'NUMBER880', {'l_i': {'n': 'Bobiverse', 'q': None, 'bad': '5', 'f': 1500}})
    up = {'series': [{'name': 'Bobiverse', 'sequence': '5'}]}; A.abs_update('i', 'l_i', 'x', up, m, 'audible_meta'); assert lib['put'] == []
    A.abs_update('i', 'l_i', 'x', up, m, F.SOURCE); assert lib['put'] == [{'series': [{'name': 'Bobiverse', 'sequence': '5'}]}]


def test_locks_and_books_outside_the_order(lib):
    lib['tags'] = ['lock_subtitle']; assert lib['run']() == {}; lib['tags'] = ['lock_all']; assert lib['run']() == {}; lib['tags'] = []
    assert lib['run'](only={'x'}) == {} and lib['run'](faulty={'l_i'}) == {} and lib['put'] == []
    lib['journal'](field='subtitle', old='', new='Historischer Roman', source='manual'); A.journal_last('', 'title'); A._JOURNAL_LAST.clear(); assert lib['run']() == {} and lib['put'] == []


def test_a_doubt_is_noted_and_goes_again(lib):
    lib['m'].update(title='An Kyle Achilles', subtitle=''); lib['run'](); assert json.load(open(os.path.join(A.SCRIPT_DIR, F.FILE)))['l_i']['doubt'][0][0] == 'F2661' and lib['put'] == []
    lib['m'].update(title='Auf Probe'); lib['run'](); assert json.load(open(os.path.join(A.SCRIPT_DIR, F.FILE))) == {}


def test_the_first_value_of_the_journal_is_the_files(lib):
    lib['journal'](field='series', old=[{'name': 'Themis', 'sequence': '1'}], new=[], source='number880'); lib['journal'](field='series', old=[], new=[{'name': 'X', 'sequence': None}], source='book_page')
    A.journal_last('', 'title'); at, who = F.shelf(A, E, [('l', lib['item']())]); assert F.book(A, E, __import__('abs_series'), 'l_i', lib['item'](), at, who).raw['series'] == [('Themis', '1')]
