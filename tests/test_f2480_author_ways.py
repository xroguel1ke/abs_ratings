"""F2480 - F2484 (2026-12-26): two more ways from our book to its author (Wikidata without a date or by the series, Open Library's record), the author ID both keep, and a good text that was refused."""
import json, os, re, sys, time
os.environ['CONFIG_DIR'] = __import__('tempfile').mkdtemp(); os.environ['DATA_DIR'] = __import__('tempfile').mkdtemp()

import pytest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_f773_authors import A, E, M, EB, LIB, author, env, item, photo  # noqa: E402,F401
import author_sources as S  # noqa: E402

DAY = 86400
TEXT = 'Jane Doe (born 5 May 1960) is a British novelist from Whitby. She worked as a lighthouse keeper on Skomer before she began to write.'
c_ = lambda *v: [{'rank': 'normal', 'mainsnak': {'datavalue': {'value': x}}} for x in v]


class Net:
    """The hosts with what they know; down: these give no answer."""
    def __init__(self):
        self.asked, self.down, self.works, self.people, self.docs, self.recs, self.back, self.cut = [], set(), {}, {}, [], {}, {}, 0
    def person(self, q, name, **k): self.people[q] = {'name': name, 'text': TEXT.replace('Jane Doe', name), 'pic': f'{name}.jpg', 'ol': [], 'az': [], 'alias': [], 'human': 'Q5', 'd': '', **k}
    def __call__(self, url, params, accept, free=False):
        host = url.split('/')[2]; assert free, 'never out of the budget of the years'
        self.asked.append((host, params))
        if host in self.down: return None
        if host == 'query.wikidata.org':
            q = params['query']; row = lambda **k: {a: {'value': b} for a, b in k.items()}
            if 'P648' in q: return {'results': {'bindings': [row(p='http://www.wikidata.org/entity/' + p, k=k) for k, ps in self.back.items() for p in ps if f'"{k}"' in q]}}
            assert 'P577' not in q and 'Q13442814' in q
            out = [row(t=t, au='http://www.wikidata.org/entity/' + a, ans='|'.join([self.people[a]['name'], *self.people[a]['alias']])) for t, as_ in self.works.items() if f'"{t}"@en' in q for a in as_]
            if self.cut and q.count('@en') > self.cut: out += [row(t='x', au='http://x/Q0', ans='x')] * S.ROWS
            return {'results': {'bindings': out}}
        if host == 'www.wikidata.org':
            ids = params['ids'].split('|'); assert len(ids) <= 50; P = self.people
            return {'entities': {q: {'labels': {'en': {'value': P[q]['name']}}, 'aliases': {'en': [{'value': x} for x in P[q]['alias']]}, 'descriptions': {'en': {'value': P[q]['d']}} if P[q]['d'] else {},
                                     'claims': {'P31': c_({'id': P[q]['human']}), 'P18': c_(P[q]['pic']) if P[q]['pic'] else [], 'P648': c_(*P[q]['ol']), 'P4862': c_(*P[q]['az'])}, 'sitelinks': {'enwiki': {'title': q}} if P[q]['text'] else {}} for q in ids}}
        if host == 'commons.wikimedia.org':
            return {'query': {'pages': {str(i): {'title': t, 'imageinfo': [{'url': 'https://upload.wikimedia.org/' + t[5:].replace(' ', '_'), 'width': 400, 'mime': 'image/jpeg', 'extmetadata': {'LicenseShortName': {'value': 'CC BY 4.0'}}}]} for i, t in enumerate(params['titles'].split('|'))}}}
        if host == 'en.wikipedia.org': return {'query': {'pages': {q: {'title': q, 'extract': self.people[q]['text'], 'pageprops': {'wikibase_item': q}} for q in params['titles'].split('|')}}}
        assert host == 'openlibrary.org'
        return {'docs': self.docs} if 'search' in url else self.recs[re.search(r'OL\d+A', url)[0]]
    def hosts(self): return [h for h, _ in self.asked]


@pytest.fixture
def net(env, monkeypatch):
    n = Net(); monkeypatch.setattr(S.YS, '_get', n); monkeypatch.setattr(S.YS, 'ENABLED', True); monkeypatch.setattr(S.YS, 'SIMULATED', False); monkeypatch.setattr(S.YS, 'CACHE', {}); monkeypatch.setattr(S, 'ebooks', lambda *a: 0)
    monkeypatch.setattr(A, 'EBOOK_LIBRARY_IDS', [EB])
    def run(*titles, name='Jane Doe', series='', aud=None, **k):
        st, s, j = env({LIB: [author('a1', name, **k)]}, {LIB: [item(f'i{i}', t, name, series=series) for i, t in enumerate(titles or ['The Red Fox'])]}, None, aud); return st, s.find('a1'), j
    n.run, n.dir = run, env.dir
    n.state = lambda: json.loads(env.dir.joinpath(M.STATE).read_text())['a1']
    return n


# ------------------------------------------------------------------------------------------------- F2481 Wikidata without a date
def test_a_work_without_a_date(net):
    net.person('Q9', 'Jane Doe'); net.works = {'The Red Fox': ['Q9']}
    st, a, j = net.run(); assert a['description'] == f'{TEXT} {S.WIKI}' and a['imagePath'] and st['complete'] == 1
    assert 'openlibrary.org' not in net.hosts()                                                                                 # nothing is missing: nobody else is asked


def test_the_series_and_the_short_title(net):
    net.person('Q9', 'Jane Doe'); net.works = {'Fox Hunters': ['Q9']}; assert net.run('Volume 3', series='The Fox Hunters #3')[1]['description']
    assert set(S.asked2481({'names': ['Jane Doe'], 'books': [{'title': 'Roots: The Saga of a Family', 'series': 'The Fox Hunters #3'}]})) == {'The Fox Hunters', 'Fox Hunters', 'Roots: The Saga of a Family', 'Roots'}
    assert S.asked2481({'names': ['Malcolm X'], 'books': [{'title': 'Malcolm X', 'series': ''}]}) == {}                           # a book called like its author says nothing


def test_only_people_of_this_name_are_looked_up(net):
    """429 on 2026-12-26: a common title has dozens of authors."""
    for i in range(30): net.person(f'Q1{i}', f'Mary Major{i}')
    net.person('Q9', 'Jane Doe'); net.works = {'The Red Fox': [*net.people]}; net.run(); assert [p['ids'] for h, p in net.asked if h == 'www.wikidata.org'] == ['Q9']


def test_no_other_person(net):
    net.person('Q9', 'Jane Doe', human='Q16017119'); net.works = {'The Red Fox': ['Q9']}; assert not net.run()[1]['description']  # a collective pen name
    os.remove(net.dir / M.STATE); net.person('Q9', 'Jane Doe'); net.person('Q8', 'Jane Doe'); net.works = {'The Red Fox': ['Q9', 'Q8']}; assert not net.run()[1]['description']   # two of one name
    os.remove(net.dir / M.STATE); net.people.clear(); net.person('Q9', 'Ann Roe', alias=['Jane Doe']); net.works = {'The Red Fox': ['Q9']}; assert not net.run()[1]['description']  # a pen name nobody explains


def test_a_name_with_a_title_is_no_pen_name():
    M.A, M.E = A, E; e = lambda lab, *n: {'q5': 1, 'lab': [lab], 'n': [lab, *n]}; p = {'names': ['Baroness Emma Orczy']}
    assert S._ours2481(e('Emma Orczy', 'Baroness Emma Orczy'), p) and not S._ours2481(e('Anna Roe', 'Baroness Emma Orczy'), p) and not S._ours2481(e('Emma Orczy'), {'names': ['Emma Peel']})


def test_one_common_word_needs_a_life_that_fits(net):
    net.person('Q9', 'Jane Doe', text='Jane Doe is a Canadian curler who won three medals. She lives in Regina with her two children.', d='curler'); net.works = {'Evolution': ['Q9']}
    assert not net.run('Evolution')[1]['description']
    os.remove(net.dir / M.STATE); net.person('Q9', 'Jane Doe'); assert net.run('Evolution')[1]['description']


def test_a_cut_off_answer_is_asked_in_smaller_parts():
    M.A, M.E = A, E; n = Net(); n.person('Q9', 'Jane Doe'); n.works = {'Red Fox 7': ['Q9']}; n.cut = 10; old = S.YS._get; S.YS._get = n; c = {}
    try: assert S.by_work2481([{'names': [f'Jane Doe'], 'books': [{'title': f'Red Fox {i}', 'series': ''}]} for i in range(20)], c)
    finally: S.YS._get = old
    assert len(c['wdt']) == 20 and [list(v['a']) for v in c['wdt'].values() if v['a']] == [['Q9']]


@pytest.mark.parametrize('host', ['query.wikidata.org', 'www.wikidata.org', 'openlibrary.org'])
def test_no_answer_is_not_nothing_found(net, host):
    net.person('Q9', 'Jane Doe', ol=['OL1A'], text=TEXT + ' Her first novel was The Red Fox.'); net.docs = [{'title': 'The Red Fox', 'author_name': ['Jane Doe'], 'author_key': ['OL1A']}]; net.recs = {'OL1A': {'name': 'Jane Doe', 'remote_ids': {'wikidata': 'Q9'}}}
    net.down = {host}; _, a, _ = net.run(); x = net.state(); assert not a['description'] and x['again'] == 1 and M.due(a, x, time.time() + 2 * DAY)
    net.down = set(); os.remove(net.dir / M.STATE); assert net.run()[1]['description']


# ------------------------------------------------------------------------------------------------- F2482 Open Library
def ol(net, q='Q9', back=('OL1A',), rec=None, **k):
    net.person('Q9', 'Jane Doe', ol=list(back), **{'text': TEXT + ' Her first novel was The Red Fox.', **k}); net.docs = [{'title': 'The Red Fox', 'author_name': ['Mary Major', 'Jane Doe'], 'author_key': ['OL7A', 'OL1A']}]
    net.recs = {'OL1A': {'name': 'Jane Doe', 'remote_ids': {'wikidata': q} if q else {}, 'photos': [55, 66], **(rec or {})}}


def test_open_library_leads_to_the_person(net):
    ol(net); st, a, j = net.run(); assert a['description'].startswith('Jane Doe (born') and a['imagePath'] and 'OL7A' not in str(net.asked)
    n = len(net.asked); M.run_task(A, [LIB]); assert len(net.asked) == n


def test_both_sides_have_to_name_each_other(net):
    ol(net, back=['OL99A']); assert not net.run()[1]['description']
    os.remove(net.dir / M.STATE); ol(net, rec={'bio': 'Undifferentiated'}); assert not net.run()[1]['description']               # namesakes in one record ('Andrew Roberts')
    os.remove(net.dir / M.STATE); ol(net, text='Jane Doe is a Canadian curler who won three medals. She lives in Regina.'); assert not net.run()[1]['description']


def test_wikidata_names_the_record(net):
    """'Svante Pääbo': Open Library has no number, Wikidata knows the record."""
    ol(net, q=''); assert not net.run()[1]['description']
    os.remove(net.dir / M.STATE); net.back = {'OL1A': ['Q9', 'Q8']}; net.person('Q8', 'Jane Doe'); assert not net.run()[1]['description']   # two people claim it
    os.remove(net.dir / M.STATE); net.back = {'OL1A': ['Q9']}; assert net.run()[1]['description']


def test_no_photo_from_open_library(net):
    """One in 59 was another man: anybody can put one there."""
    ol(net, pic=''); _, a, j = net.run(); assert a['description'] and not a['imagePath'] and not any(x[3] == 'author_image' for x in j)


def test_open_library_is_asked_for_a_text_only(net):
    ol(net, pic=''); net.works = {'The Red Fox': ['Q9']}; net.run(); assert 'openlibrary.org' not in net.hosts()


def test_open_library_forty_people_a_run(net, monkeypatch):
    monkeypatch.setattr(S, 'OL_RUN', 0); ol(net); _, a, _ = net.run(); assert 'openlibrary.org' not in net.hosts() and net.state()['again'] == 2  # F2993
    monkeypatch.setattr(S, 'OL_RUN', 40); net.works = {'The Red Fox': ['Q9']}; ol(net, text=''); monkeypatch.setattr(S, 'OL_RUN', 0); os.remove(net.dir / M.STATE)
    _, a, _ = net.run(); assert a['imagePath'] and not a['description'] and net.state()['again'] == 2                            # what is known is written at once, the text is asked for tomorrow


def test_a_name_of_three_parts_is_no_coincidence():
    """'Charles C. Mann', '1491': one word as a title, and the article says nothing that fits."""
    M.A, M.E = A, E
    def ask(ours, theirs, title='1491'):
        p = {'names': [ours], 'books': [{'id': 'i', 'key': 'k', 'title': title, 'series': '', 'nf': True}]}; k = S._key2481(p)
        return S.person2481(p, {'wdt': {k: {'t': 1, 'a': {'Q9': [title]}}}, 'wdp': {'Q9': {'q5': 1, 'n': [theirs], 'lab': [theirs], 'ten': f'{theirs} is a Canadian curler.'}}}, True)
    assert ask('Charles C. Mann', 'Charles C. Mann')['q'] == 'Q9' and not ask('Charles Mann', 'Charles Mann') and not ask('Charles C. Mann', 'Charles Mann') and not ask('Charles Mann', 'Charles C. Mann')


def test_nothing_to_ask_is_an_answer(net):
    net.run('Jane Doe'); assert not net.asked and not net.state().get('again')


def test_few_people_in_a_quick_run(net, monkeypatch):
    ol(net); monkeypatch.setattr(S, 'OL_NEW', 0); p = lambda: {'names': ['Jane Doe'], 'books': [{'id': 'i', 'key': 'k', 'title': 'The Red Fox', 'series': ''}]}; M.A, M.E = A, E
    q = p(); c = {}; assert not S.load([q], c, stock=False) and q['later'] and S.person(q, c) is None and S.load([p()], c) and S.person(p(), c)['q'] == 'Q9'


def test_open_library_text_without_a_person():
    M.A, M.E = A, E; p = {'names': ['Ken Roe'], 'wiki': {}, 'books': [{'title': 'Game Theory', 'series': '', 'nf': True, 'genres': ['Economics']}]}
    c = lambda bio: {'olp': {S._key2481(p): {'t': 1, 'r': [{'k': 'OL1A', 'ts': ['Game Theory'], 'name': 'Ken Roe', 'q': '', 'bio': bio}]}}}
    assert S.ol2482(p, c('*Ken Roe* is an economist.')) == {'bio': 'Ken Roe is an economist.', 'az': []}
    assert not S.ol2482(p, c('Ken Roe is a dentist.'))['bio'] and not S.ol2482(p, c('Ken Roe is an economist. Source: https://en.wikipedia.org/x'))['bio'] and not S.ol2482({**p, 'split': True}, c('Ken Roe is an economist.'))


# ------------------------------------------------------------------------------------------------- F2484 the author ID, F2480, F2483
def test_the_author_id_at_wikidata_proves_the_page(net):
    net.person('Q9', 'Jane Doe', pic='', az=['B000000001']); net.works = {'The Red Fox': ['Q9']}; page = {'B000000001': ('Jane Doe', 'Jane Doe lives in Regina.', 'http://p/1.jpg')}
    st, a, j = net.run(aud=page); assert a['imagePath'] and a['asin'] == 'B000000001' and any('author ID at Wikidata' in str(x[6]) for x in j)
    os.remove(net.dir / M.STATE); net.people['Q9']['az'] = []; assert not net.run(aud=page, asin='B000000001')[1]['imagePath']
    os.remove(net.dir / M.STATE); net.people['Q9']['az'] = ['B000000001']; assert not net.run(aud={'B000000001': ('Mary Major', 'x', 'http://p/1.jpg')})[1]['imagePath']   # the page is somebody else's


def test_the_name_in_its_own_script(net):
    """'author ID belongs to' (the Japanese spelling of Miya Kazuki)."""
    net.person('Q9', 'Jane Doe', pic='', az=['B000000001'], alias=['香月 美夜']); net.works = {'The Red Fox': ['Q9']}; assert net.run(aud={'B000000001': ('香月美夜', '', 'http://p/1.jpg')})[1]['imagePath']


def test_the_good_text_comes_back_over_a_damaged_one(env, monkeypatch):
    """F2480 'Ryan Cahill': ABS had loaded the shop's damaged page over our text; ours was refused as 'written last time' and the field stayed empty."""
    good = 'Ryan Cahill is the award-winning author of an epic fantasy series. He lives in New Zealand.'; monkeypatch.setattr(M, 'wrote', lambda i, f: good); monkeypatch.setattr(M, 'undone', lambda *a: False)
    s = type('X', (), {'patch': lambda self, u, json=None, **k: type('R', (), {'status_code': 200, 'text': '', 'json': lambda self: {'author': json}})()})(); monkeypatch.setattr(A, 'abs_session', s); monkeypatch.setattr(A, 'DRY_RUN', False)
    a = {'id': 'a1', 'name': 'Ryan Cahill', 'description': None}
    assert M.write_author(LIB, {**a, '_bad_text': 'Grab your free copy of "The Fall" by signing up at  Ryan Cahill is an epic Fantasy author from Dublin.'}, 'author_description', good, 'x')
    assert not M.write_author(LIB, {**a, 'description': good.replace('award-winning', 'award&#45;winning')}, 'author_description', good, 'x')   # F1881 stays: ABS' own spelling of our text
    assert not M.write_author(LIB, {**a, 'description': good.replace('He lives', 'He &amp; lives')}, 'author_description', good, 'x')


def test_light_novel_writer_is_a_person():
    M.A, M.E = A, E
    assert not M.bio_fault('Fuse is a Japanese light novel writer. He is best known as the creator of a fantasy series.', ['Fuse']) and M.bio_fault('Fuse is a Japanese light novel series about a slime. He is its author.', ['Fuse']) == 'text describes a book'


def test_a_lost_space_before_a_title():
    M.A, M.E = A, E; p = {'names': ['Jane Doe'], 'books': [{'id': 'i'}]}
    assert S.own_pages(p, {'eb': {'i': {'a': {M.key_of('Jane Doe'): 'Jane Doe is the author ofStarcraft and often of McDonald.'}}}}) == ['Jane Doe is the author of Starcraft and often of McDonald.']


# ------------------------------------------------------------------------------------------------- second review
def test_your_own_text_stays_beside_a_foreign_author_id(env, monkeypatch):
    """ABS holds the ID of somebody else: his text goes, ours comes back (F2480) - a text you wrote or changed yourself stays."""
    ours = 'Jane Doe is a British novelist from Whitby. She worked as a lighthouse keeper on Skomer before she wrote The Red Fox.'; his = 'Mary Major is a dentist from Regina & a mother of two. She likes to skate.'
    monkeypatch.setattr(M, 'wrote', lambda i, f: ours if f == 'author_description' else '')
    def go(text):
        for f in (M.STATE, M.CACHE): (env.dir / f).unlink(missing_ok=True)
        _, s, _ = env({LIB: [author('a1', 'Jane Doe', asin='B000000002', description=text)]}, {LIB: [item('i1', 'The Red Fox', 'Jane Doe', asin='BOOK1')]}, None, {'B000000002': ('Mary Major', his, ''), 'B000000001': ('Jane Doe', ours, '')}, {'Jane Doe': {'B000000001'}})
        return s.find('a1')
    assert go(his.replace('&', '&amp;'))['description'] == ours and go(his)['asin'] == 'B000000001'
    for mine in ('She is my neighbour, and her garden is the finest of the whole street.', ours.replace('Whitby.', 'Whitby (I met her there).'), ours + ' Read in 2019.'):
        a = go(mine); assert a['description'] == mine and a['asin'] == 'B000000001', mine


def test_a_lost_space_in_a_text_we_wrote():
    M.A, M.E = A, E; d = 'Jeff Grubb is the author ofStarcraft: Liberty. His job is building worlds, his hobby is explaining them to others.'
    assert M.mend(d, 'Jeff Grubb') == d.replace('ofStarcraft', 'of Starcraft') and M.mend(M.mend(d, 'Jeff Grubb'), 'Jeff Grubb') == M.mend(d, 'Jeff Grubb')


def test_waiting_for_a_turn_is_no_look(net, monkeypatch):
    """258 people, 40 a run: the days before a person's turn do not use up the looks after 30 and 90 days."""
    monkeypatch.setattr(S, 'OL_RUN', 0); ol(net); net.run(); f = net.dir / M.STATE
    for _ in range(3): x = json.loads(f.read_text()); x['a1']['t'] -= 2 * DAY; f.write_text(json.dumps(x)); M.run_task(A, [LIB]); assert net.state()['again'] == 2 and net.state()['n'] == 1


def test_two_people_of_one_trade_in_one_record(net):
    """Andrew Roberts: 'A History of Zambia' is another historian's, in the same record at Open Library."""
    M.A, M.E = A, E; e = {'q5': 1, 'n': ['Andrew Roberts'], 'lab': ['Andrew Roberts'], 'ol': ['OL1A'], 'ten': 'Andrew Roberts is an English historian and journalist. He read history at Cambridge and wrote a life of Napoleon.'}
    def ask(ts, name='Andrew Roberts', g='History'):
        p = {'names': [name], 'books': [{'id': str(i), 'key': 'k', 'title': t, 'series': '', 'nf': True, 'genres': [g]} for i, t in enumerate(ts)]}; k = S._key2481(p)
        return S.person2481(p, {'wdt': {k: {'t': 1, 'a': {}}}, 'olp': {k: {'t': 1, 'r': [{'k': 'OL1A', 'ts': ts, 'name': name, 'q': 'Q9', 'bio': ''}]}}, 'wdp': {'Q9': {**e, 'n': [name], 'lab': [name]}}})
    assert not ask(['A History of Zambia']) and ask(['Napoleon'])['q'] == 'Q9' and ask(['A History of Zambia', 'The Storm of War'])['q'] == 'Q9' and ask(['A History of Zambia'], 'Andrew David Roberts')['q'] == 'Q9'


def test_a_man_who_died_a_century_ago():
    """'Straw Dogs' (2002) of John Gray: Wikidata's entry names an art critic, 1850 - 1894."""
    M.A, M.E = A, E
    def ask(d, ten='John Miller Gray was a Scottish art critic and curator.', title='Straw Dogs'):
        p = {'names': ['John Gray'], 'books': [{'id': 'i', 'key': 'k', 'title': title, 'series': '', 'nf': True, 'genres': ['Philosophy']}]}; k = S._key2481(p)
        return S.person2481(p, {'wdt': {k: {'t': 1, 'a': {'Q9': [title]}}}, 'wdp': {'Q9': {'q5': 1, 'n': ['John Gray'], 'lab': ['John Gray'], 'd': d, 'ten': ten}}}, True)
    assert not ask('British writer on art and curator; (1850-1894)') and not ask('', 'John Gray (3 May 1850 – 22 March 1894) was a Scottish art critic.') and not ask('', 'John Gray (May 3, 1850 – March 22, 1894) was a critic.')
    assert ask('British writer (born 1948)') and ask('American astronaut (1930–2021)') and ask('(1850-1894)', 'John Gray was a philosopher.') and ask('(1850-1894)', "He wrote 'Straw Dogs'.")
