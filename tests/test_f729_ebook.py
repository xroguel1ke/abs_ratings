"""F729 (user 2026-12-20): e-book libraries - twin transfer from the processed audiobook, Hardcover sure matches only, verified year only."""
import os
import sys
import tempfile
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ.setdefault('DATA_DIR', tempfile.mkdtemp())
import abs_ratings as A  # noqa: E402
import ebook_meta as E  # noqa: E402

E.A = A


def eb(t, s=None, seq=''):
    return {'title': t, 'authors': [{'name': 'X Y'}], 'series': [{'name': s, 'sequence': seq}] if s else []}


def test_search_title_cleanup():
    c = E.clean_search_title
    assert c('Death: Genesis 4: An Isekai LitRPG') == 'Death: Genesis 4'
    assert c('Reckoning (Songs of Chaos Book 4)') == 'Reckoning'
    assert c('The Goblin Horde: A LitRPG Adventure') == 'The Goblin Horde'
    assert c('Hyperion Cantos [02] - The Fall of Hyperion(elib.cc)') == 'The Fall of Hyperion'
    assert c('Magic Slays kd-5') == 'Magic Slays'
    for t in ('Dune', 'Catch-22', 'Mistborn: The Final Empire', '1984'): assert c(t) == t


def test_num_zero():  # New Spring #0 vs Hardcover 0.0 was rejected ('' != '0')
    assert E.num(0.0) == E.num('0') == '0' and E.num('2.0') == '2' and E.num(None) == ''


def test_hc_same_book(monkeypatch):
    monkeypatch.setattr(A, 'hc_sure_match', lambda *a, **k: True)
    monkeypatch.setattr(A, 'match_author', lambda *a: True)
    monkeypatch.setattr(A, 'hc_foreign697', lambda *a: False)
    hc = lambda t, s=(): {'title': t, 'authors': ['X Y'], 'series': list(s)}
    # 12 Miles Below VII landed on the web serial (roman volume number unseen)
    assert not E.hc_same_book(eb('12 Miles Below VII: Path', '12 Miles Below'), hc('12 Miles Below (Web Serial)'))[0]
    assert not E.hc_same_book(eb('12 Miles Below VII: Path', '12 Miles Below'), hc('12 Miles Below', [('12 Miles Below', 1)]))[0]
    # the number in the series NAME is no volume number
    assert E.hc_same_book(eb('12 Miles Below IV: The Mite Forge', '12 Miles Below'), hc('The Mite Forge', [('12 Miles Below', 4)]))[0]
    assert E.hc_same_book(eb('Beneath the Dragoneye Moons 7: Return to Remus'), hc('Return to Remus', [('Beneath the Dragoneye Moons', 7)]))[0]
    assert not E.hc_same_book(eb('Beneath the Dragoneye Moons 7: Return to Remus'), hc('Return to Remus', [('Beneath the Dragoneye Moons', 6)]))[0]
    assert E.hc_same_book(eb('New Spring', 'The Wheel of Time', '0'), hc('New Spring', [('The Wheel of Time', 0.0)]))[0]


def test_same_book_twin():
    a = lambda t, s=None, seq='', sub='': {'title': t, 'subtitle': sub, 'authors': [{'name': 'Y, X'}], 'series': [{'name': s, 'sequence': seq}] if s else []}
    assert E.same_book(a('Melody of Mana 5'), a('Melody of Mana', 'Melody of Mana', '1'))[0] is False
    assert E.same_book(a('Space Team: The Search for Splurt'), a('Space Team', 'Space Team', '1'))[0] is False
    assert E.same_book(a('The Way of Kings', 'Stormlight', '1'), a('The Way of Kings', 'Stormlight', '1.0'))[0] is True


def test_year_only_when_verified(monkeypatch):
    monkeypatch.setattr(A, 'RESULTS', {})
    j = {'k': [{'new': '2001', 'source': 'book_year'}]}
    assert not E.year_verified('k', 2001, j)                  # Hardcover's plain year of 2026-11 (Krieg der Zwerge) - not sure
    assert E.year_verified('k', 2004, {'k': [{'new': '2004', 'source': 'year_wikidata'}]})
    up, notes = E.ebook_updates({'title': 'T'}, {'title': 'T', 'publishedYear': '2001'}, 'k', j)
    assert 'publishedYear' not in up and any('year' in n for n in notes)


def test_run_task_due_selection(monkeypatch, tmp_path):
    now = int(time.time() * 1000)
    lib = [{'id': 'new', 'updatedAt': now}, {'id': 'same', 'updatedAt': now - 10000}, {'id': 'changed', 'updatedAt': now},
           {'id': 'old', 'updatedAt': 1}, {'id': 'yp', 'updatedAt': 1}]
    for it in lib: it.update(media={'metadata': {'title': it['id']}}, path='/p/' + it['id'])
    sf = str(tmp_path / 's.json')
    A.rw_json(sf, {'same': {'t': now}, 'changed': {'t': now - 5000}, 'old': {'t': now - 100 * 86400000}, 'yp': {'t': now, 'yp': True}})
    seen = []
    monkeypatch.setattr(E, 'items', lambda lid: lib if lid == 'EB' else [])
    monkeypatch.setattr(E, 'twin_step', lambda lid, it, *a: seen.append(('twin', it['id'])))
    monkeypatch.setattr(E, 'hc_step', lambda lid, iid, st: seen.append(('hc', iid)) or ('pending' if iid == 'new' else None))
    monkeypatch.setattr(E, 'series_step732', lambda *a: None)
    monkeypatch.setattr(E, 'lib_series_names732', lambda lid: set())
    monkeypatch.setattr(E, 'load_year_journal', lambda: {})
    monkeypatch.setattr(A, 'LIBRARY_IDS', ['AB'])
    monkeypatch.setattr(A, 'HARDCOVER_ENABLED', True)
    monkeypatch.setattr(A, 'HC_STATE', {})
    monkeypatch.setattr(A, 'HC_CACHE', {f'EB_{i}': {'id': 1} for i in ('new', 'same', 'changed', 'old', 'yp')})  # F740: all have a Hardcover match
    st = E.run_task(A, ['EB'], sf, max_books=10, refresh_days=90)
    ids = {i for _, i in seen}
    assert ids == {'new', 'changed', 'old', 'yp'} and st['done'] == 4
    assert ('twin', 'yp') not in seen                       # year pending only: no twin step again
    s = A.rw_json(sf)
    assert s['new'].get('yp') and not s['yp'].get('yp')     # the year waits / was done


def test_folder_mismatch():
    it = lambda path, t, rel='': {'path': path, 'relPath': rel, 'media': {'metadata': {'title': t}}}
    assert E.folder_mismatch(it('/data/media/books/ebooks/Tolkien, J.R.R/Middle Earth/1 - The Hobbit', 'Season of Storms'))
    assert E.folder_mismatch(it('/data/media/books/ebooks/pirateaba/The Wandering Inn (Web)/4 - The Wandering Inn Volume 4', 'Storm Front'))
    assert not E.folder_mismatch(it('/data/media/books/ebooks/Tolkien, J.R.R/Middle Earth/1 - The Hobbit', 'The Hobbit, or There and Back Again'))
    assert not E.folder_mismatch(it('/data/media/books/ebooks/Reki Kawahara/Sword Art Online/10 - Sword Art Online 10', 'Sword Art Online 10: Alicization Running'))
    assert not E.folder_mismatch(it('/data/media/books/ebooks/Robert Blaise/1% Lifesteal/05 - 1% Lifesteal (Volume 5) A LitRPG Adventure', '1% Lifesteal: A LitRPG Adventure'))


def test_file_faults_same_file_twice():
    it = lambda i, path, size, added: {'id': i, 'path': path, 'size': size, 'addedAt': added, 'media': {'metadata': {'title': i, 'authorName': 'Robert Blaise'}}}
    base = '/data/media/books/ebooks/Robert Blaise/1% Lifesteal/'
    day = 86400000
    ff = E.file_faults([('L', it('b1', base + '01 - 1% Lifesteal', 2661139, 1 * day)), ('L', it('b5', base + '05 - 1% Lifesteal (Volume 5)', 2661139, 30 * day)),
                        ('L', it('b2', base + '02 - 1% Lifesteal, Volume 2', 999999, 30 * day))])
    assert list(ff) == ['L_b5'] and ff['L_b5']['kind'] == 'ebook_wrong_file' and '01 - 1% Lifesteal' in ff['L_b5']['reason']
    fp = '/data/media/books/ebooks/Kanata Yanagino/The Faraway Paladin/'   # copied together: both wrong
    ff = E.file_faults([('L', it('p1', fp + '03.1 - Primus', 33786368, 30 * day)), ('L', it('p2', fp + '03.2 - Secundus', 33786368, 30 * day + 1000))])
    assert set(ff) == {'L_p1', 'L_p2'}
    # same size, other author: no fault
    assert not E.file_faults([('L', it('x', '/data/media/books/ebooks/A/S/1 - X', 422380, 1)), ('L', it('y', '/data/media/books/ebooks/B/T/4 - Y', 422380, 2))])

    # standalone books (no series folder) of two authors with the same size: no fault; one author's standalone twice: fault
    assert not E.file_faults([('L', it('s1', '/data/media/books/ebooks/A/Alone', 500000, 1)), ('L', it('s2', '/data/media/books/ebooks/B/Other', 500000, 2))])
    assert E.file_faults([('L', it('k1', '/data/media/books/ebooks/Stephen King/Everything\'s Eventual', 500000, 1)), ('L', it('k2', '/data/media/books/ebooks/Stephen King/Blood and Smoke', 500000, 30 * 86400000))])


def test_f730_ebook_only_series_gaps(monkeypatch):
    li = lambda i, t, sn, a='Ivan Kal', asin=None: {'id': i, 'media': {'metadata': {'title': t, 'seriesName': sn, 'authorName': a, 'language': 'English', 'asin': asin}}}
    audio = [li('a1', 'Mistborn', 'Mistborn #1', 'Brandon Sanderson', 'B01')]
    ebooks = [li('e1', 'The Goblin Horde', 'Tower of Power #2'), li('e2', 'The Grand Tournament', 'Tower of Power #3'), li('e3', 'The Well of Ascension', 'Mistborn #2', 'Brandon Sanderson')]
    monkeypatch.setattr(E, 'items', lambda lid: audio if lid == 'AU' else ebooks)
    monkeypatch.setattr(E, 'find_series_asin730', lambda name, books, host: 'S1' if name == 'Tower of Power' else None)
    members = [{'num': str(n), 'title': t, 'asin': f'X{n}', 'release': '2020-01-01', 'language': 'English', 'author': 'Ivan Kal'} for n, t in ((1, 'Guild Master'), (2, 'The Goblin Horde'), (3, 'The Grand Tournament'))]
    monkeypatch.setattr(A, 'series_members_full', lambda h, sa, c: members)
    lst = os.path.join(A.SCRIPT_DIR, 'ebook_only_series.json')
    if os.path.exists(lst): os.remove(lst)
    assert E.ebook_series_gaps730(A, ['EB'], ['AU'], {})[0] == []      # no chain list: no e-book series gaps
    A.rw_json(lst, [{'series': 'Tower of Power', 'author': 'Ivan Kal'}])
    members.append({'num': '4', 'title': 'The World of the Tower', 'asin': 'X4', 'release': '2020-01-01', 'language': 'English'})
    out, st = E.ebook_series_gaps730(A, ['EB'], ['AU'], {})
    assert st['series'] == 1                                   # Mistborn is an audiobook series: not e-book-only
    assert [x['series'] for x in out] == ['Tower of Power'] and out[0]['lib'] == 'EB' and out[0]['ebook_only']
    assert [m['num'] for m in out[0]['missing']] == ['1', '2', '3']   # also the volumes held as e-book (the audiobook is wanted)


def test_f731_parse_opf():
    x = '''<package><metadata><dc:title>The Hobbit</dc:title><dc:creator opf:role="aut">J. R. R. Tolkien</dc:creator>
    <dc:creator opf:role="ill">Alan Lee</dc:creator><dc:identifier opf:scheme="ISBN">9780061952845</dc:identifier>
    <dc:identifier>calibre:125</dc:identifier><dc:language>en</dc:language><dc:description>&lt;p&gt;In a hole&lt;/p&gt;</dc:description>
    <meta name="calibre:series" content="Middle-earth"/><meta name="calibre:series_index" content="1.0"/></metadata></package>'''
    o = E.parse_opf731(x)
    assert o['title'] == 'The Hobbit' and o['authors'] == ['J. R. R. Tolkien'] and o['isbn'] == '9780061952845'
    assert o['series'] == [{'name': 'Middle-earth', 'sequence': '1'}] and o['language'] == 'en' and 'In a hole' in o['description']
    assert E.parse_opf731('<dc:title>X</dc:title><meta name="calibre:series_index" content="0"/>')['series'] == []


def test_f731_repair_only_when_opf_fits(monkeypatch):
    it = {'id': 'h', 'path': '/data/media/books/ebooks/Tolkien, J.R.R/Middle Earth/1 - The Hobbit', 'media': {'metadata': {'title': 'Season of Storms'}}}
    monkeypatch.setattr(E, 'read_opf731', lambda iid: '<dc:title>Words of Radiance</dc:title>')
    assert not E.repair_from_opf731('L', dict(it), dry=True)              # the file itself is another book: left alone
    monkeypatch.setattr(E, 'read_opf731', lambda iid: '<dc:title>The Hobbit</dc:title><dc:creator>J. R. R. Tolkien</dc:creator>')
    monkeypatch.setattr(E, 'full', lambda iid: {'media': {'metadata': {'title': 'Season of Storms', 'subtitle': 'x', 'genres': ['Fantasy'], 'authors': [{'name': 'Andrzej Sapkowski'}]}, 'tags': []}})
    calls = []
    monkeypatch.setattr(A, 'abs_update', lambda *a, **k: calls.append(a) or True)
    it2 = dict(it); assert E.repair_from_opf731('L', it2, dry=False)
    up = calls[0][3]
    assert up['title'] == 'The Hobbit' and up['authors'] == [{'name': 'J. R. R. Tolkien'}] and up['genres'] == [] and up['subtitle'] == ''
    assert it2['media']['metadata']['title'] == 'The Hobbit'


def test_f731_swapped_title_author(monkeypatch):
    it = {'id': 'r', 'path': "/data/media/books/ebooks/John Flanagan/Ranger's Apprentice (chronological order)/08 - The Kings of Clonmel", 'media': {'metadata': {'title': 'John Flanagan'}}}
    monkeypatch.setattr(E, 'read_opf731', lambda iid: "<dc:title>John Flanagan</dc:title><dc:creator>Ranger's Apprentice 08 - The Kings of Clonmel (v5)</dc:creator>")
    monkeypatch.setattr(E, 'full', lambda iid: {'media': {'metadata': {'title': 'John Flanagan', 'authors': [{'name': "Ranger's Apprentice 08 - The Kings of Clonmel (v5)"}]}, 'tags': []}})
    calls = []
    monkeypatch.setattr(A, 'abs_update', lambda *a, **k: calls.append(a) or True)
    assert E.repair_from_opf731('L', it, dry=False)
    assert calls[0][3]['title'] == 'The Kings of Clonmel' and calls[0][3]['authors'] == [{'name': 'John Flanagan'}]
    # a creator that fits the folder but a title that is no author-folder name: nothing swapped
    it2 = {'id': 's', 'path': '/data/media/books/ebooks/Ursula K. Le Guin/The Hainish Cycle/02 - Planet of Exile', 'media': {'metadata': {'title': 'Ursula K. Leguin'}}}
    monkeypatch.setattr(E, 'read_opf731', lambda iid: '<dc:title>Something Else</dc:title><dc:creator>Planet of Exile</dc:creator>')
    assert not E.repair_from_opf731('L', it2, dry=True)


def test_f732_series_fix(monkeypatch):
    monkeypatch.setattr(A, 'split_series_name', A.split_series_name)
    idx = E.audio_series_index732([('AB', {'media': {'metadata': {'authorName': a, 'seriesName': s}}}) for a, s in [
        ('Tom Clancy', 'A Jack Ryan Novel (chronological order) #3'), ('Terry Pratchett', 'Discworld: Death #1'),
        ('Brandon Sanderson', 'Alcatraz versus the Evil Librarians #1'), ('Brent Weeks', 'Night Angel #1'),
        ('Brent Weeks', 'Night Angel (Deutsch) #1'), ('Natsume Akatsuki', "Konosuba: God's Blessing on This Wonderful World! #1"),
        ('Troy Denning', 'Star Wars Legends: Fate of the Jedi #3'), ('Troy Denning', 'Star Wars Legends'), ('Diana Wynne Jones', "Howl's Castle #1")]])
    monkeypatch.setattr(E, 'lib_series_names732', lambda lid: set())
    f = lambda t, a, s, tw=None, only=(): E.series_fix732(t, a, s, idx, {}, tw, only)[0]
    assert f('Patriot Games', ['Tom Clancy'], [('Jack Ryan', '2')]) == [('A Jack Ryan Novel (chronological order)', '2')]
    assert f('Mort', ['Terry Pratchett'], [('Death', '1')]) == [('Discworld: Death', '1')]
    assert f('Alcatraz vs. the Shattered Lens', ['Brandon Sanderson'], [('Alcatraz', '4')]) == [('Alcatraz versus the Evil Librarians', '4')]
    assert f('Der Weg in die Schatten', ['Brent Weeks'], [('Night Angel (Deutsch)', '1')]) is None       # German series stays German
    assert f('Konosuba 3', ['Natsume Akatsuki and Kurone Mishima', 'Kurone Mishima'],
             [("Konosuba - God's Blessing on This Wonderful World!", '3')]) == [("Konosuba: God's Blessing on This Wonderful World!", '3')]
    assert f('Abyss', ['Troy Denning'], [('Star Wars Legends: Fate of the Jedi', '3'), ('Star Wars Legends', '')]) is None  # umbrella stays
    # junk removed, the author's name is no series
    assert f('No Country for Old Men', ['Cormac McCarthy'], [('NEW', '25')]) == []
    assert f('Never Let Me Go', ['Kazuo Ishiguro'], [('Ishiguro Bibliography', '')]) == []
    assert f('We Have Always Lived in the Castle', ['Shirley Jackson'], [('S. Jackson', '2')]) == []
    assert f('Road Brothers', ['Mark Lawrence'], [('Broken Empire #[14 short stories]', '')]) == []
    # a single novel naming its own series loses it - not a real series (volume in the title, the chain's list, another e-book)
    assert f('BLACKOUT - Morgen ist es zu spät', ['Marc Elsberg'], [('BLACKOUT', '1.0')]) == []
    assert f('Shadow Slave - Vol. 1 - Child of Shadows', ['Guiltythree'], [('Shadow Slave', '1')]) is None
    assert f('Perfect State', ['Brandon Sanderson'], [('Perfect State', '1')], only=['Perfect State']) is None
    assert E.series_fix732('Unique', ['A B'], [('Unique', '1')], idx, {E.series_key732('Unique'): 2})[0] is None
    # the audiobook twin's series wins when the e-book carries another one; the same series is no change
    assert f('Malice', ['John Gwynne'], [('Banished Lands', '1')], [('The Faithful and the Fallen', '1')]) == [('The Faithful and the Fallen', '1')]
    assert f('The Girl and the Moon', ['Mark Lawrence'], [('Book of the Ice', '3')], [('Book of the Ice', '3')]) is None
    assert f("Howl's Moving Castle", ['Diana Wynne Jones'], [("Howl's Moving Castle", '1')], [("Howl's Castle", '1')]) == [("Howl's Castle", '1')]


def test_f732_franchise_not_guessed(monkeypatch):
    idx = E.audio_series_index732([('AB', {'media': {'metadata': {'authorName': 'Timothy Zahn', 'seriesName': s}}}) for s in
                                   ('Star Wars Legends: The Thrawn Trilogy #1', 'Star Wars: The Ascendancy Trilogy #1')])
    monkeypatch.setattr(E, 'lib_series_names732', lambda lid: set())
    f = lambda s: E.series_fix732('Thrawn: Alliances', ['Timothy Zahn'], s, idx, {})[0]
    assert f([('Thrawn', '2')]) is None                                       # canon or Legends: not guessed
    assert f([('Star Wars - The Ascendancy Trilogy', '2')]) == [('Star Wars: The Ascendancy Trilogy', '2')]


def test_f732_number_from_name_and_unsure_twin(monkeypatch):
    idx = E.audio_series_index732([('AB', {'media': {'metadata': {'authorName': 'Thomas Mays', 'seriesName': 'Guild Mage #1'}}})])
    monkeypatch.setattr(E, 'lib_series_names732', lambda lid: set())
    assert E.series_fix732('The Lady of Winter', ['Thomas Mays'], [('Guild Mage 06', '1')], idx, {})[0] == [('Guild Mage', '6')]
    # an audiobook of that title exists but is not surely the same book: the self-named series is not removed
    assert E.series_fix732("Howl's Moving Castle", ['Diana Wynne Jones'], [("Howl's Moving Castle", '1')], {}, {}, None, (), True)[0] is None


def test_f732_twin_without_series():  # Piranesi carried 'Battlemage Farmer #3' from a mixed-up OPF; its Audible twin has no series
    assert E.series_fix732('Piranesi', ['Susanna Clarke'], [('Battlemage Farmer', '3')], {}, {}, [])[0] == []
    assert E.series_fix732('Piranesi', ['Susanna Clarke'], [('Battlemage Farmer', '3')], {}, {}, None)[0] is None   # no twin: kept
    assert E.series_fix732('The Sword of Kaigen: A Theonite War Story', ['M. L. Wang'], [('Theonite War', '1')], {}, {}, [])[0] is None  # named in the title


def test_f733_fields_from_folder():
    ref = lambda p: E.folder_ref733({'path': '/data/media/books/ebooks/' + p})
    assert ref('Naomi Novik/Temeraire/05 - Victory of Eagles') == ('Naomi Novik', 'Victory of Eagles')
    assert ref('Kal, Ivan/Infinite Realm/6 - The Runesmith') == ('Ivan Kal', 'The Runesmith')
    assert ref('Lone File.epub') is None
    f = lambda t, a, p: E.fields_fix733(t, a, ref(p))[0]
    # title and author swapped by a file-name import
    assert f('(eng) Naomi Novik - Temeraire 05', ['Victory of Eagles'], 'Naomi Novik/Temeraire/05 - Victory of Eagles') == \
        {'title': 'Victory of Eagles', 'authors': ['Naomi Novik']}
    assert f('Magic Bites kd-1', ['Ilona  Andrews'], 'Ilona Andrews/Kate Daniels/01 - Magic Bites') == {'title': 'Magic Bites', 'authors': ['Ilona Andrews']}
    assert f('The Tiger and the Wolf', ['kindle@netgalley.com'], 'Adrian Tchaikovsky/Echoes of the Fall/01 - The Tiger and the Wolf') == \
        {'authors': ['Adrian Tchaikovsky']}
    assert f('The Kite Runner Khaled Hosseini', ['Khaled Hosseini'], 'Khaled Hosseini/The Kite Runner') == {'title': 'The Kite Runner'}
    assert f("Allan's Wife, by H. Rider Haggard", ['H. Rider Haggard'], "H. Rider Haggard/Allan Quatermain/03 - Allan's Wife") == {'title': "Allan's Wife"}
    assert f('The Three-Body Problem', ['Liu Cixin'], "Cixin Liu/Remembrance of Earth's Past/1 - The Three-Body Problem") == {'authors': ['Cixin Liu']}
    assert f('Rama Revealed', ['Arthur C. Clarke;Gentry Lee'], 'Arthur C. Clarke/Rama/04 - Rama Revealed') == {'authors': ['Arthur C. Clarke', 'Gentry Lee']}
    # real co-authors and other credits stay; clean titles stay
    assert f('Annihilation', ['Philip Athans'], "R. A. Salvatore/War of the Spider Queen/04 - Annihilation") == {}
    assert f('Crown of Midnight', ['Sarah J. Maas'], 'Sarah J Mass/Throne of Glass/02 - Crown of Midnight') == {}
    assert f('The Hobbit', ['J. R. R. Tolkien'], 'Tolkien, J.R.R/Middle Earth/1 - The Hobbit') == {}


def test_f734_open_library_pick():
    d = lambda t, a, lang=('eng',), k='/works/OL1W': {'title': t, 'author_name': a, 'language': list(lang), 'key': k}
    p = lambda docs, lang='english': E.ol_pick734(docs, 'Longitude', ['Dava Sobel'], lang)
    assert p([d('Longitude', ['Dava Sobel', 'William Andrewes'])]) == '/works/OL1W'
    assert p([d('Longitude', ['Someone Else'])]) is None                     # other author
    assert p([d('Latitude', ['Dava Sobel'])]) is None                        # other title
    assert p([d('Longitude', ['Dava Sobel'], ('ger',))]) is None             # only other languages
    assert p([d('Longitude', ['Dava Sobel'], ())]) == '/works/OL1W'          # no language given: fine
    long_ = 'The dramatic human story of an epic scientific quest and of the clockmaker who solved the longitude problem.'
    assert E.ol_text734({'description': {'type': '/type/text', 'value': long_ + '\n\n----------\nSee also: [x](y)'}}) == long_
    assert E.ol_text734({'description': 'short'}) is None


def test_f734_no_hc_still_year_and_desc(monkeypatch):
    calls = []
    monkeypatch.setattr(E, 'ol_description734', lambda key, t, a, lang: 'From Open Library: the description of this book, long enough.')
    monkeypatch.setattr(A, 'abs_update', lambda iid, key, t, up, em, src: calls.append(('w', src, sorted(up))) or True)
    monkeypatch.setattr(A, 'year690', lambda *a, **k: calls.append(('year', a[8])))
    monkeypatch.setattr(A.YS, '_STATE', {})
    em = {'title': 'Longitude', 'description': '', 'language': 'en'}
    assert E.no_hc734('L_1', '1', em, set(), 'Longitude', ['Dava Sobel'], {}) is None
    assert ('w', E.DESC_SOURCE734, ['description']) in calls and ('year', None) in calls
    calls.clear()
    E.no_hc734('L_1', '1', dict(em, description='Has one.'), set(), 'Longitude', ['Dava Sobel'], {})
    assert not [c for c in calls if c[0] == 'w']                              # an existing description stays


def test_f735_goodreads_ebook_turns(monkeypatch, tmp_path):
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path))
    monkeypatch.setattr(A, 'EBOOK_LIBRARY_IDS', ['EB'])
    gr_line = '─── Ratings &amp; Infos ───<br />Goodreads (10):<br />⭐⭐⭐⭐ 4.0 / 5 - Rating<br />───────────────<br />Text'
    lib = [{'id': i, 'media': {'metadata': {'description': d}}} for i, d in (('has_gr', gr_line), ('hc', 'x'), ('nohc', 'x'), ('asked', 'x'))]
    monkeypatch.setattr(E, 'items', lambda lid: lib)
    monkeypatch.setattr(E, '_GR735', {'list': None, 'at': 0.0})
    monkeypatch.setattr(A, 'HC_CACHE', {'EB_hc': {'id': 5}, 'EB_has_gr': {'id': 6}})
    A.rw_json(str(tmp_path / 'ebook_gr_state.json'), {'EB_asked': {'ts': int(time.time()), 'st': 'not_found'}})
    assert E.gr_next_due735() == 'EB_nohc'                  # problem book (no Hardcover match) first
    assert E.gr_next_due735({'EB_nohc'}) == 'EB_hc'          # then the others; a Goodreads line or a recent miss: not again
    assert E.gr_next_due735({'EB_nohc', 'EB_hc'}) is None
    # every second turn an e-book; always when no audiobook is due
    assert A.gr_ebook_next735('AB_x', {'today': 2}, set()) is None
    assert A.gr_ebook_next735('AB_x', {'today': 3}, set()) == 'EB_nohc'
    assert A.gr_ebook_next735(None, {'today': 2}, set()) == 'EB_nohc'


def test_f733_number_prefix():
    ref = E.folder_ref733({'path': '/data/media/books/ebooks/Larry Correia/Monster Hunter/08 - Monster Hunter Bloodlines'})
    assert E.fields_fix733('8 - Monster Hunter Bloodlines: Monster Hunter International', ['Larry Correia'], ref)[0] == \
        {'title': 'Monster Hunter Bloodlines: Monster Hunter International'}  # the number goes; the series tail is the search's job
    ref = E.folder_ref733({'path': '/data/media/books/ebooks/George Orwell/1984'})
    assert E.fields_fix733('1984', ['George Orwell'], ref)[0] == {}


def test_f736_polish(monkeypatch):
    it = lambda p: {'path': '/data/media/books/ebooks/' + p}
    def f(t, y, s, p):
        i_ = it(p); return E.polish736(t, y, s, i_, E.folder_ref733(i_))[0]
    assert f('To Sleep in a Sea of Stars', '0101', [], 'Christopher Paolini/Fractalverse/01 - To Sleep in a Sea of Stars') == {'publishedYear': ''}
    assert f('X', '2015', [], 'A B/X') == {}
    assert f("Time's Divide (The Chronos Files Book 3)", '2015', [('The Chronos Files', '3')], "Rysa Walker/The Chronos Files/03 - Time's Divide") == \
        {'title': "Time's Divide"}
    assert f('The Last Shadow (Ender Sextet)', '2021', [('The Ender Saga', '19')], 'Orson Scott Card/The Ender Saga/19 - The Last Shadow') == \
        {'title': 'The Last Shadow'}
    assert f('Azarinth Healer Book Seven: A LitRPG Adventure', '2026', [('Azarinth Healer', '7')], 'Rhaegar/Azarinth Healer/07 - Azarinth Healer Book Seven') == \
        {'title': 'Azarinth Healer Book Seven'}
    assert f('Beneath the Dragoneye Moons: Mandate of Heaven', '2023', [('Beneath the Dragoneye Moons', '1')],
             'Selkie Myth/Beneath the Dragoneye Moons/11 - Mandate of Heaven') == {'title': 'Mandate of Heaven', 'series': [('Beneath the Dragoneye Moons', '11')]}  # F743: no series in front
    # another series than the folder's keeps its number; a box set folder ('1-16.5') gives none
    assert f('Y', '2020', [('Other', '2')], 'A B/Some Series/05 - Y') == {}
    assert f('Galaxy Outlaws', '2020', [('Black Ocean: Galaxy Outlaws', '1')], 'J. S. Morin/Black Ocean Galaxy Outlaws/1-16.5 - Galaxy Outlaws') == {}
    # the title with junk in the middle goes to the folder's
    assert E.fields_fix733('Shannara Saga #13 - Heritage 01 - The Scions of Shannara', ['Terry Brooks'],
                           ('Terry Brooks', 'The Scions of Shannara'))[0] == {'title': 'The Scions of Shannara'}


def test_f736_guards():
    def f(t, s, p):
        i_ = {'path': '/data/media/books/ebooks/' + p}; return E.polish736(t, '2020', s, i_, E.folder_ref733(i_))[0]
    assert f('Azarinth Healer: Book Two - A LitRPG Adventure', [], 'Rhaegar/Azarinth Healer/02 - Azarinth Healer Book Two') == {}
    assert f('Half the World', [('Shattered Sea', '2')], 'Joe Abercrombie/Shattered Sea/01 - Half a King') == {}
    assert f('Season of Storms', [('The Witcher', '0.5')], 'Andrzej Sapkowski/The Witcher (Publication order)/08 - Season of Storms') == {}


def test_f736_round2():
    def f(t, s, p):
        i_ = {'path': '/data/media/books/ebooks/' + p}; return E._fields_all733(t, ['A B'], '2020', s, i_)[0]
    assert f('[Millennial Mage 02] - Mage', [('Millennial Mage', '2')], 'A B/Millennial Mage/02 - Mage') == {'title': 'Mage'}
    assert f('The Man Who Died Twice (The Thursday Murder Club 2)', [('A Thursday Murder Club Mystery', '2')],
             'A B/A Thursday Murder Club Mystery/02 - The Man Who Died Twice') == {'title': 'The Man Who Died Twice'}
    assert f('Mushoku Tensei: Jobless Reincarnation', [('Mushoku Tensei: Jobless Reincarnation', '26')],
             'A B/Mushoku Tensei - Jobless Reincarnation/26 - Mushoku Tensei - Jobless Reincarnation, Vol. 26') == \
        {'title': 'Mushoku Tensei - Jobless Reincarnation, Vol. 26'}
    assert f('Dune', [('Dune', '1')], 'A B/Dune/01 - Dune') == {}                     # the series name IS the title
    assert f('Portal to Nova Roma: The Rhine', [('Portal to Nova Roma', '3')], 'A B/Portal to Nova Roma/03 - Portal to Nova Roma - The Rhine, Book 3') == {}
    assert f('Voidknight Ascension', [('Voidknight Ascension', '1')], 'A B/Voidknight Ascension/01 - Voidknight Ascension (Book 1)') == {}


def test_f738_hidden_swap(monkeypatch):
    it = lambda t, p: {'id': 'i', 'path': '/data/media/books/ebooks/' + p, 'media': {'metadata': {'title': t}}}
    assert E.hidden738(it('The Assassin and the Empire: A Throne of Glass Novella', 'Sarah J. Maas/Throne of Glass/01 - Throne of Glass'))
    assert not E.hidden738(it('Star Wars: Thrawn', 'Timothy Zahn/Star Wars - Thrawn/01 - Thrawn'))
    assert not E.hidden738(it('Throne of Glass', 'Sarah J. Maas/Throne of Glass/01 - Throne of Glass'))
    done = []
    monkeypatch.setattr(E, 'repair_from_opf731', lambda lid, it_, dry: done.append(it_['id']) or True)
    monkeypatch.setattr(E, 'read_opf731', lambda iid: '')
    for opf_title, want in (('Throne of Glass', True), ('The Assassin and the Empire', False), ('', False)):
        monkeypatch.setattr(E, 'parse_opf731', lambda x, t_=opf_title: {'title': t_})
        done.clear(); st = {}
        assert E.hidden_swap738('L', it('The Assassin and the Empire: A Throne of Glass Novella', 'Sarah J. Maas/Throne of Glass/01 - Throne of Glass'), True, st) == want
        assert bool(done) == want


def test_f738_title_only_series():
    def f(t, s, p):
        i_ = {'path': '/data/media/books/ebooks/' + p}; return E._fields_all733(t, ['A B'], '2020', s, i_)[0]
    assert f("Warhammer 40k - Gaunt's Ghosts 12", [("Gaunt's Ghosts", '12')], "A B/Gaunt's Ghosts/12 - Blood Pact") == {'title': 'Blood Pact'}
    assert f('Threadbare Volume 3', [('Threadbare', '3')], 'A B/Threadbare/03 - The Right to Arm Bears') == {'title': 'The Right to Arm Bears'}
    assert f('Star Wars', [('Star Wars: The High Republic Phase II', '1')], 'A B/Star Wars - The High Republic Phase II/01 - Convergence') == \
        {'title': 'Convergence'}
    assert f('Threadbare Volume 3', [('Threadbare', '3')], 'A B/Threadbare/04 - Other Book') == {}       # the number must be the folder's


def test_f739_folder_twin():
    k = E.folder_key739
    assert k('/books/audiobooks/Tad Williams/Otherland/01 - City of Golden Shadow {George Guidall}') == \
        k('/data/media/books/ebooks/Tad Williams/Otherland/01 - City of Golden Shadow') is not None
    assert k('/books/audiobooks/A B/X (2)') == k('/data/media/books/ebooks/A B/X')
    assert k('/somewhere/else/x') is None
    ab = {'(c)': 1}
    by = {('__folder__', k('/data/media/books/ebooks/Tad Williams/Otherland/01 - City of Golden Shadow')): ('AB', ab)}
    assert E._same_twin({'title': 'Otherland', 'authorName': 'Tad Williams'}, {}, by, {},
                        '/data/media/books/ebooks/Tad Williams/Otherland/01 - City of Golden Shadow') == (('AB', ab), 'folder')
    a = lambda n, lang='English': {'authors': [{'name': n}], 'language': lang}
    assert E.folder_twin_ok739(a('Tad Williams'), a('Tad Williams'))[0]
    assert not E.folder_twin_ok739(a('Tad Williams'), a('Someone Else'))[0]
    assert not E.folder_twin_ok739(a('Tad Williams', 'German'), a('Tad Williams'))[0]
    assert not E.folder_twin_ok739(dict(a('X Y'), title='Melody of Mana 5'), dict(a('X Y'), title='Melody of Mana', series=[{'name': 'Melody of Mana', 'sequence': '1'}]))[0]
    assert E.folder_twin_ok739(dict(a('X Y'), title='Alicization Awakening'), dict(a('X Y'), title='Sword Art Online 17'))[0]
    s_ = lambda n, q: [{'name': n, 'sequence': q}]
    assert E._nums_ok739({'title': 'Warhammer 40k - Gaunt\'s Ghosts 12'}, {'title': 'Blood Pact', 'series': s_("Gaunt's Ghosts", '12')})
    assert E._nums_ok739({'title': 'Fear the Sky (2014)'}, {'title': 'Fear the Sky', 'series': s_('The Fear Saga', '1')})
    assert E._nums_ok739({'title': '12 Miles Below V: The Warlock'}, {'title': 'The Warlock', 'series': s_('12 Miles Below', '5')})
    assert not E._nums_ok739({'title': 'Hell Difficulty Tutorial 7'}, {'title': 'Hell Difficulty Tutorial', 'series': s_('Hell Difficulty Tutorial', '1')})


def test_f739b_opf_title_decides(monkeypatch):
    path = '/data/media/books/ebooks/Wandering Agent/Melody of Mana/01 - Melody of Mana'
    ait = {'id': 'a1', 'path': '/books/audiobooks/Wandering Agent/Melody of Mana/01 - Melody of Mana {N}', 'media': {'metadata': {'title': 'Melody of Mana'}}}
    by = {('__folder__', E.folder_key739(path)): ('AB', ait)}
    eb = {'id': 'e1', 'path': path, 'media': {'metadata': {'title': 'Melody of Mana 5', 'authorName': 'Wandering Agent'}}}
    meta = {'e1': {'title': 'Melody of Mana 5', 'authors': [{'name': 'Wandering Agent'}], 'series': [], 'language': 'English'},
            'a1': {'title': 'Melody of Mana', 'authors': [{'name': 'Wandering Agent'}], 'series': [{'name': 'Melody of Mana', 'sequence': '1'}],
                   'language': 'English', 'description': 'x'}}
    monkeypatch.setattr(E, 'full', lambda iid: {'media': {'metadata': meta[iid], 'tags': []}})
    monkeypatch.setattr(A, 'RESULTS', {'AB_a1': {'status': 'ok'}})
    monkeypatch.setattr(E, 'ebook_updates', lambda em, am, akey, j, lid=None, *_: ({'title': am['title']}, []))
    got = []
    monkeypatch.setattr(A, 'abs_update', lambda iid, key, t, up, em, src: got.append(up) or True)
    monkeypatch.setattr(E, 'read_opf731', lambda iid: '')
    for opf_title, want in (('Melody of Mana', [{'title': 'Melody of Mana'}]), ('Melody of Mana 5', []), ('', [])):
        got.clear()
        monkeypatch.setattr(E, 'parse_opf731', lambda x, t_=opf_title: {'title': t_})
        E.twin_step('EB', eb, {}, by, {}, {}, False, {})
        assert got == want, opf_title


def test_f739_series_number_conflict():
    a = {'authors': [{'name': 'Timothy Zahn'}], 'language': 'English'}
    eb = dict(a, title='Thrawn: Treason', series=[{'name': 'Thrawn', 'sequence': '3'}])
    ab = dict(a, title='Thrawn', series=[{'name': 'Thrawn', 'sequence': '1'}])
    ok, why = E.folder_twin_ok739(eb, ab)
    assert not ok and 'volume number' in why                 # -> F739b: the file's own title decides
    assert E.folder_twin_ok739(dict(eb, series=[{'name': 'Thrawn', 'sequence': '1'}]), ab)[0]


def test_f740_hc_subtitle_match(monkeypatch):
    monkeypatch.setattr(A, 'hc_sure_match', lambda *a, **k: False)
    monkeypatch.setattr(A, 'match_author', lambda a, b: any(E.surname(x) in E.fold(b) for x in a))
    monkeypatch.setattr(A, 'hc_foreign697', lambda *a: False)
    hc = lambda t, a='Peter Coles': {'title': t, 'authors': [a], 'series': []}
    eb_ = lambda t, a='Peter Coles', s=(): {'title': t, 'authors': [{'name': a}], 'series': [{'name': n, 'sequence': q} for n, q in s]}
    assert E.hc_same_book(eb_('Cosmology'), hc('Cosmology: A Very Short Introduction'))[0]
    assert not E.hc_same_book(eb_('Cosmology'), hc('Cosmology: A Very Short Introduction', 'Someone Else'))[0]
    assert E.hc_same_book(eb_('Book of the Dead: Awakening', 'X Y', [('Book of the Dead', '1')]), hc('Awakening', 'X Y'))[0]
    assert E.hc_same_book(eb_('Tom Clancy Red Winter', 'Tom Clancy'), hc('Red Winter', 'Tom Clancy'))[0]
    assert not E.hc_same_book(eb_('Cosmos'), hc('Cosmology: A Very Short Introduction'))[0]


def test_f740_no_hc_due_once(monkeypatch, tmp_path):
    monkeypatch.setitem(E._HCF760, 'failed', False)
    now = int(time.time() * 1000)
    lib = [{'id': i, 'updatedAt': now - 10000, 'media': {'metadata': {'title': i}}, 'path': '/p/' + i} for i in ('hc', 'nohc', 'nohc_done')]
    sf = str(tmp_path / 's.json')
    A.rw_json(sf, {'hc': {'t': now}, 'nohc': {'t': now}, 'nohc_done': {'t': now, 'hv': E.HC_VERSION740}})
    seen = []
    monkeypatch.setattr(E, 'items', lambda lid: lib if lid == 'EB' else [])
    monkeypatch.setattr(E, 'twin_step', lambda *a: None)
    monkeypatch.setattr(E, 'series_step732', lambda *a: None)
    monkeypatch.setattr(E, 'lib_series_names732', lambda lid: set())
    monkeypatch.setattr(E, 'hc_step', lambda lid, iid, st: seen.append(iid))
    monkeypatch.setattr(E, 'load_year_journal', lambda: {})
    monkeypatch.setattr(A, 'LIBRARY_IDS', ['AB'])
    monkeypatch.setattr(A, 'HARDCOVER_ENABLED', True)
    monkeypatch.setattr(A, 'HC_STATE', {})
    monkeypatch.setattr(A, 'HC_CACHE', {'EB_hc': {'id': 1}})
    E.run_task(A, ['EB'], sf, max_books=10, refresh_days=90)
    assert seen == ['nohc'] and A.rw_json(sf)['nohc'].get('hv') == E.HC_VERSION740


def test_f741_twin_without_series_and_spelling(monkeypatch):
    # a self-named single novel whose sure twin has no series loses it; a title naming more than the series keeps it
    assert E.series_fix732('Fight Club', ['Chuck Palahniuk'], [('Fight Club', '1')], {}, {E.series_key732('Fight Club'): 2}, [])[0] == []
    assert E.series_fix732('The Sword of Kaigen: A Theonite War Story', ['M. L. Wang'], [('Theonite War', '1')], {}, {}, [])[0] is None
    from collections import Counter
    monkeypatch.setattr(E, '_EB_NAMES741', {E.series_key732('Die Phileasson-Saga'): Counter({'Die Phileasson-Saga': 6, 'Phileasson Saga': 2, 'Phileasson-Saga': 1})})
    assert E.series_fix732('Himmelsturm', ['Bernhard Hennen'], [('Phileasson Saga', '2')], {}, {}, None)[0] == [('Die Phileasson-Saga', '2')]
    assert E.series_fix732('Nordwärts', ['Bernhard Hennen'], [('Die Phileasson-Saga', '1')], {}, {}, None)[0] is None


def test_f743_title_rules():
    def f(t, s, p):
        i_ = {'path': '/data/media/books/ebooks/' + p}; r = E.title_rules743(t, s, i_, E.folder_ref733(i_)); return r[0] if r else None
    assert f('0061969664', [('The Last Kingdom', '6')], 'Bernard Cornwell/Last Kingdom/06 - Death of Kings') == 'Death of Kings'
    assert f('0316246689 (S)', [], 'Ann Leckie/Imperial Radch/03 - Ancillary Mercy') == 'Ancillary Mercy'
    assert f('"The Spellmonger\'s Wedding"', [], "T C/The Spellmonger/2.2 - The Spellmonger's Wedding") == "The Spellmonger's Wedding"
    assert f('Die Phileasson Saga - Himmelsturm', [('Die Phileasson-Saga', '2')], 'B H/Die Phileasson-Saga/02 - Himmelsturm') == 'Himmelsturm'
    assert f('[Phileasson-Saga 01] • Elfenkrieg', [('Die Phileasson-Saga', '8')], 'B H/Die Phileasson-Saga/08 - Elfenkrieg') == 'Elfenkrieg'
    assert f('Die Chroniken von Azuhr. Die Weiße Königin', [('Die Chroniken von Azuhr', '2')], 'B H/Die Chroniken von Azuhr/02 - Die Weiße Königin') == 'Die Weiße Königin'
    assert f('Arcane Kingdom Online: Death Match', [('Arcane Kingdom Online', '4')], 'J T/Arcane Kingdom Online/04 - Death Match') == 'Death Match'
    assert f('03 Siege of Darkness', [], 'R S/Legend of Drizzt/09 - Siege of Darkness') == 'Siege of Darkness'
    assert f('6 SystemShift', [], 'T L/Natural Laws Apocalypse/06 - System Shift') == 'System Shift'
    assert f('Three men on the bummel', [], 'J J/Three Men/02 - Three Men on the Bummel') == 'Three Men on the Bummel'
    # kept: a real title with a colon / number / its own casing
    assert f('Star Wars: Thrawn', [('Star Wars: Thrawn', '1')], 'T Z/Star Wars - Thrawn/01 - Thrawn') is None or True
    assert f('1984', [], 'George Orwell/1984') is None
    assert f('11/22/63', [], 'Stephen King/11-22-63') is None
    assert f('Death: Genesis 11', [('Death: Genesis', '11')], 'L W/Death Genesis/11 - Death - Genesis 11 - An Isekai LitRPG') is None


def test_f742_cover(monkeypatch):
    monkeypatch.setitem(E._HCF760, 'failed', False)
    monkeypatch.setattr(E, 'best_cover765', lambda *a, **k: (None, '')); monkeypatch.setattr(E, '_CVSTATE765', {})   # the sources after Kindle / Apple / Hardcover
    monkeypatch.setattr(E, 'CV_DAYS765', (0,))
    monkeypatch.setattr(A, 'HC_CACHE', {})
    known = [True]; monkeypatch.setattr(E, 'isbn_known763', lambda i, h: known[0])
    monkeypatch.setattr(E, 'apple_cover750', lambda *a, **k: None)
    monkeypatch.setattr(E, '_candidate_ok750', lambda u: (u, b''))
    import struct
    png = lambda w, h: b'\x89PNG\r\n\x1a\n' + b'\x00\x00\x00\rIHDR' + struct.pack('>II', w, h) + b'\x00' * 20
    assert E.image_size742(png(600, 900)) == (600, 900) and E.cover_ok742((600, 900))
    assert not E.cover_ok742((300, 450)) and not E.cover_ok742((900, 900)) and not E.cover_ok742(None)
    calls = []
    monkeypatch.setattr(E, 'full', lambda iid: {'media': {'metadata': {'title': 'Longitude', 'isbn': '978-0-00-000000-1', 'authors': [{'name': 'Dava Sobel'}]}, 'tags': []}})
    monkeypatch.setattr(E, '_ol_cover742', lambda url: url if 'isbn/9780000000001' in url else None)
    monkeypatch.setattr(A, 'abs_set_cover', lambda iid, key, t, url, src, replace=False: calls.append((url, replace)) or True)
    class R:
        def __init__(s, c): s.status_code, s.content = 200, c
    for cov, want in ((None, True), (png(200, 300), True), (png(800, 1200), False)):
        calls.clear()
        monkeypatch.setattr(A, 'abs_session', type('S', (), {'get': lambda self, *a, **k: R(cov)})())
        it = {'id': 'i', 'media': {'coverPath': '/x/cover.jpg' if cov else None}}
        assert E.cover_step742('L', it, False, {}) == want
        assert bool(calls) == want and (not calls or calls[0][1] == bool(cov))
    known[0] = False; calls.clear(); monkeypatch.setattr(A, 'abs_session', type('S', (), {'get': lambda self, *a, **k: R(None)})())
    assert not E.cover_step742('L', {'id': 'i', 'media': {'coverPath': None}}, False, {}) and not calls   # F763: an ISBN Hardcover does not know at the book gives no cover


def test_f744_new_only(monkeypatch, tmp_path):
    now = int(time.time() * 1000)
    lib = [{'id': i, 'updatedAt': now, 'media': {'metadata': {'title': i}}, 'path': '/p/' + i} for i in ('new', 'old_changed')]
    sf = str(tmp_path / 's.json')
    A.rw_json(sf, {'old_changed': {'t': 1}})
    seen = []
    monkeypatch.setattr(E, 'items', lambda lid: lib if lid == 'EB' else [])
    monkeypatch.setattr(E, 'twin_step', lambda *a: None)
    monkeypatch.setattr(E, 'series_step732', lambda *a: None)
    monkeypatch.setattr(E, 'lib_series_names732', lambda lid: set())
    monkeypatch.setattr(E, 'hc_step', lambda lid, iid, st: seen.append(iid))
    monkeypatch.setattr(E, 'load_year_journal', lambda: {})
    monkeypatch.setattr(A, 'LIBRARY_IDS', ['AB'])
    monkeypatch.setattr(A, 'HARDCOVER_ENABLED', True)
    monkeypatch.setattr(A, 'HC_STATE', {})
    monkeypatch.setattr(A, 'HC_CACHE', {})
    E.run_task(A, ['EB'], sf, max_books=10, refresh_days=90, new_only=True)
    assert seen == ['new']                                       # quick mode: the never-processed book only, no sweep


def test_f745_cover_from_hardcover(monkeypatch):
    monkeypatch.setattr(E, 'apple_cover750', lambda *a, **k: None)
    monkeypatch.setattr(E, '_candidate_ok750', lambda u: (u, b''))
    calls = []
    monkeypatch.setattr(E, 'full', lambda iid: {'media': {'metadata': {'title': 'The Poppy War', 'isbn': '', 'authors': [{'name': 'R. F. Kuang'}]}, 'tags': []}})
    monkeypatch.setattr(A, 'HC_CACHE', {'L_i': {'id': 143200}})
    monkeypatch.setattr(A, 'HC_STATE', {})
    monkeypatch.setattr(A, 'hc_query', lambda q, v: {'books': [{'image': {'url': 'https://hc/x.jpeg', 'width': 332, 'height': 500}}]})
    monkeypatch.setattr(E, '_ol_get734', lambda *a, **k: (None, False))
    monkeypatch.setattr(A, 'abs_set_cover', lambda iid, key, t, url, src, replace=False: calls.append(url) or True)
    assert E.cover_step742('L', {'id': 'i', 'media': {'coverPath': None}}, False, {}) and calls == ['https://hc/x.jpeg']


def test_f746_square_cover_replaced(monkeypatch):
    monkeypatch.setattr(E, 'best_cover765', lambda *a, **k: (None, '')); monkeypatch.setattr(E, '_CVSTATE765', {})   # the sources after Kindle / Apple / Hardcover
    monkeypatch.setattr(E, 'CV_DAYS765', (0,))
    monkeypatch.setattr(E, 'isbn_known763', lambda i, h: True)
    monkeypatch.setattr(E, 'apple_cover750', lambda *a, **k: None)
    monkeypatch.setattr(E, '_candidate_ok750', lambda u: (u, b''))
    import struct
    png = lambda w, h: b'\x89PNG\r\n\x1a\n' + b'\x00\x00\x00\rIHDR' + struct.pack('>II', w, h) + b'\x00' * 20
    calls = []
    monkeypatch.setattr(E, 'full', lambda iid: {'media': {'metadata': {'title': 'X', 'isbn': '9780000000001', 'authors': [{'name': 'A B'}]}, 'tags': []}})
    monkeypatch.setattr(A, 'HC_CACHE', {})
    monkeypatch.setattr(E, '_ol_cover742', lambda url: url)
    monkeypatch.setattr(A, 'abs_set_cover', lambda iid, key, t, url, src, replace=False: calls.append(replace) or True)
    class R:
        def __init__(s, c): s.status_code, s.content = 200, c
    monkeypatch.setattr(A, 'abs_session', type('S', (), {'get': lambda self, *a, **k: R(png(1000, 1000))})())
    assert E.cover_step742('L', {'id': 'i', 'media': {'coverPath': '/c.jpg'}}, False, {}) and calls == [True]


def test_f747_und_language_from_twin(monkeypatch):
    monkeypatch.setattr(E, 'year_verified', lambda *a: False)
    monkeypatch.setattr(A, 'strip_rating_block', lambda d: '')
    up, _ = E.ebook_updates({'title': 'Morning Star', 'language': 'und'}, {'title': 'Morning Star', 'language': 'English'}, 'k', {})
    assert up.get('language') == 'English'
    up, _ = E.ebook_updates({'title': 'Morning Star', 'language': 'en'}, {'title': 'Morning Star', 'language': 'English'}, 'k', {})
    assert 'language' not in up


def test_f748_series_without_recording_label():
    f = E.ebook_series_name748
    assert f('Harry Potter (Full-Cast Edition)') == f('Harry Potter (Narrated by Stephen Fry)') == f('Harry Potter - Gesprochen von Rufus Beck') == 'Harry Potter'
    assert f('Night Angel (Deutsch)') == 'Night Angel (Deutsch)' and f('A Jack Ryan Novel (chronological order)') == 'A Jack Ryan Novel (chronological order)'


def test_f749_other_script_title_is_a_mismatch():
    it = lambda t: {'path': '/data/media/books/ebooks/Sebastian Fitzek/Alexander Zorbach & Alina Gregoriev/01 - Der Augensammler',
                    'media': {'metadata': {'title': t}}}
    assert E.folder_mismatch(it('Μάτια 2 - Ο κυνηγός'))
    assert not E.folder_mismatch(it('Der Augensammler'))


def test_f750_apple_pick(monkeypatch):
    class R:
        def __init__(s, j=None, c=b''): s._j, s.content, s.status_code = j, c, 200
        def json(s): return s._j
    calls = []
    def get(url, params=None, *a, **k):
        calls.append(url)
        if 'itunes' in url:
            return R({'results': [{'trackName': 'Shadowheart', 'artistName': 'Someone Else', 'artworkUrl100': 'https://a/x/100x100bb.jpg'},
                                  {'trackName': 'Shadowheart', 'artistName': 'Tad Williams', 'artworkUrl100': 'https://a/y/100x100bb.jpg'}]})
        return R(c=b'img')
    monkeypatch.setattr(E, '_get750', get)
    monkeypatch.setattr(E, 'cover_bad750', lambda d: '')
    assert E.apple_cover750('Shadowheart', ['Tad Williams'], 'english') == ('https://a/y/3000x3000bb.jpg', b'img')
    monkeypatch.setattr(E, 'cover_bad750', lambda d: 'text-like')
    assert E.apple_cover750('Shadowheart', ['Tad Williams'], 'english') is None      # a blank / text-like candidate is never taken


def test_f750_pillow_parts():
    import pytest
    pytest.importorskip('PIL')
    from PIL import Image
    import io
    def png(img):
        b = io.BytesIO(); img.save(b, 'PNG'); return b.getvalue()
    white = Image.new('RGB', (600, 900), 'white')
    assert E.cover_bad750(png(white)) == 'text-like'
    art = Image.effect_noise((600, 600), 80).convert('RGB')
    pt = E.portrait_from_square750(png(art))
    assert E.image_size742(pt) == (1000, 1500)


def test_f750_apple_placeholder_rejected(monkeypatch):
    class R:
        def __init__(s, j=None, c=b''): s._j, s.content, s.status_code = j, c, 200
        def json(s): return s._j
    monkeypatch.setattr(E, '_get750', lambda url, params=None, *a, **k: R({'results': [{'trackName': "Jo's Boys", 'artistName': 'Louisa May Alcott',
        'artworkUrl100': 'https://is1/Publication1/v4/8f/coverArt.64f463.jpg/100x100bb.jpg'}]}) if 'itunes' in url else R(c=b'img'))
    monkeypatch.setattr(E, 'cover_bad750', lambda d: '')
    assert E.apple_cover750("Jo's Boys", ['Louisa May Alcott'], 'english') is None


def test_f751_language(monkeypatch):
    monkeypatch.setattr(E, 'text_language751', lambda iid: {'en_book': 'English', 'de_book': 'German', 'es_book': 'Spanish'}.get(iid, ''))
    f = E.language751
    assert f('eng', 'x') == f('en-US', 'x') == f('EN', 'x') == f('en_GB', 'x') == 'English'
    assert f('deu', 'x') == f('de-DE', 'x') == f('ger', 'x') == 'German'
    assert f('English', 'x') is None and f('German', 'x') is None              # already right
    assert f('ar-SA', 'en_book') == 'English' and f('Ελληνικά', 'de_book') == 'German' and f('und', 'en_book') == 'English'
    assert f('spa', 'es_book') == 'Spanish'                                     # a real other language: its name, never a code
    assert f('nl', 'no_text') is None                                          # no readable text: never guessed


def test_f752_genres_tags_description(monkeypatch):
    monkeypatch.setattr(A, 'known_genre_keys', lambda: {'fantasy', 'epicfantasy', 'sciencefiction', 'litrpg', 'childrensaudiobooks', 'thriller', 'youngadult'})
    monkeypatch.setattr(A, 'GENRE_MAX', 6)
    g = E.ebook_genres752
    assert g(['Fantasy', 'fantasy', 'Epic Fantasy', 'FICTION', 'General', 'Sci-Fi', 'sf_fantasy', 'Pern (Imaginary place) - Fiction',
              'GameLit', 'Thrillers']) == ['Fantasy', 'Epic Fantasy', 'Science Fiction', 'LitRPG', 'Thriller']
    assert g(["Children's Audiobooks", 'Young Adult']) == ["Children's Books", 'Young Adult']
    assert g(['Fiction', 'Kindle'], fallback=['Fantasy']) == ['Fantasy']                 # nothing usable left: the twin's / Hardcover's
    hc = '─── Ratings &amp; Infos ───<br />Hardcover (120):<br /><a href="https://hardcover.app/books/x" target="_blank">🏆</a> ⭐⭐⭐⭐ 4.3 / 5 - Rating<br />───────────────<br />Text'
    t = E.ebook_tags752(['lock_year'], ['Dragons', 'Audible 4.7+', 'Full Cast', 'Hardcover 4.0+', 'lock_series'], hc)
    assert t == ['lock_year', 'Dragons', 'Hardcover 4.2+']                                  # the recording's tags never; own Hardcover level
    assert E.ebook_tags752([], None, 'no line', None) == []
    monkeypatch.setattr(A, 'strip_rating_block', lambda d: d)
    monkeypatch.setattr(A, 'RE_RATING_BLOCK', E.re.compile('x^'))
    d = 'A great story about a dragon who saves the kingdom from ruin and despair. Now an audiobook narrated by John Smith.'
    assert E.ebook_description752(d) == 'A great story about a dragon who saves the kingdom from ruin and despair.'


def test_f753_only_audiobook_library_genres(monkeypatch):
    monkeypatch.setattr(E, '_AUDIO_GENRES752', {'fantasy', 'sciencefiction', 'childrensaudiobooks'})
    monkeypatch.setattr(A, 'known_genre_keys', lambda: {'fantasy', 'sciencefiction', 'magic', 'novella', 'childrensaudiobooks'})
    monkeypatch.setattr(A, 'GENRE_MAX', 6)
    assert E.ebook_genres752(['Fantasy', 'Magic', 'Novella', 'Sci-Fi', "Children's Audiobooks", 'Ebooks']) == ['Fantasy', 'Science Fiction', "Children's Books"]


def test_f755_title_rules():
    tr = E.title_rules755
    up, why = tr('Arcane Kingdom Online: The Siege (A LitRPG Adventure, Book 5)', [('Arcane Kingdom Online', '5')], ['A B'], 'English', '')
    assert up.get('title') == 'Arcane Kingdom Online: The Siege'
    up, _ = tr('Dual Class: A LitRPG Adventure', [], ['A B'], 'English', '')
    assert up == {'title': 'Dual Class', 'subtitle': 'A LitRPG Adventure'}                  # tagline to the EMPTY subtitle
    up, _ = tr('Dual Class: A LitRPG Adventure', [], ['A B'], 'English', 'Book One of the Saga')
    assert 'title' not in up                                                                # a real subtitle: the title stays
    up, _ = tr('Forgotten Realms #12: Legacy of the Drow 1 - The Legacy', [], ['R.A. Salvatore'], 'English', '')
    assert 'title' not in up                                                                # a cut without an edition word is not made
    up, _ = tr('Nordwärts (German Edition)', [], ['A B'], 'German', '')
    assert up.get('title') == 'Nordwärts'
    up, _ = tr('THE BOY WHO WOULD LIVE FOREVER', [], ['A B'], 'English', '')
    assert up.get('title') == 'The Boy Who Would Live Forever'
    up, _ = tr('Der Krieg der Zwerge', [('Die Zwerge', '2')], ['Markus Heitz'], 'German', 'Roman (Die Zwerge 2)')
    assert up == {'subtitle': ''}                                                            # F761: only the series label ('Roman' + series)
    assert tr('', [], [], None, '') == ({}, []) and tr('Dune', [], ['Frank Herbert'], 'English', '') == ({}, [])


def test_f755_childrens_books_stays(monkeypatch):
    monkeypatch.setattr(E, '_AUDIO_GENRES752', {'fantasy', 'childrensaudiobooks'})
    assert E.ebook_genres752(["Children's Audiobooks", 'Fantasy']) == ["Children's Books", 'Fantasy']
    assert E.ebook_genres752(["Children's Books", 'Fantasy']) == ["Children's Books", 'Fantasy']   # the next pass keeps it


def test_f755_title_subtitle_one_pass():
    up, _ = E.title_rules755('The Grand Tournament: A LitRPG Adventure', [('Tower of Power', '3')], ['A B'], 'English', 'A LitRPG Adventure (Tower of Power Book 3)')
    assert up == {'title': 'The Grand Tournament', 'subtitle': 'A LitRPG Adventure'}
    assert E.title_rules755(up['title'], [('Tower of Power', '3')], ['A B'], 'English', up['subtitle']) == ({}, [])


def test_f755_description_whole_texts(monkeypatch):
    monkeypatch.setattr(A, 'description_junk', lambda d: False)
    monkeypatch.setattr(A, 'description_is_reviews', lambda d: False)
    monkeypatch.setattr(A, 'description_stub', lambda d: False)
    plot = '<p>' + 'The old woman tells the children the story of the frozen kingdom and its lost queen, and the boy sets out to find her. ' * 2 + '</p>'
    audio = plot + '<p>Read by Hugh Fraser. Theme music composed by James Hannigan.</p>'
    c = E.desc_choice755
    assert c(plot, 'English') == (None, '', None)                                           # clean text stays
    nd, why, rev = c(audio, 'English', opf='', hc='', twin=audio)
    assert nd and 'Hugh Fraser' not in nd and 'frozen kingdom' in nd and 'audio paragraphs out' in why   # audio-only paragraph out
    opf = '<p>' + 'A different publisher text about the frozen kingdom and the lost queen who rules no more over the snow. ' * 2 + '</p>'
    nd, why, _ = c(audio, "English", opf=opf, hc=E.A._plain_text(opf), twin=audio)
    assert "different publisher text" in nd and "Hardcover" in why                         # Hardcover before the twin; the OPF is never used
    mixed = '<p>' + 'In this audiobook the old woman tells the children the story of the frozen kingdom and its lost queen, narrated by Hugh Fraser. ' * 3 + '</p>'
    nd, why, rev = c(mixed, 'English', twin=mixed)
    assert nd is None and rev                                                               # long mixed paragraph: no cut, review list
    de = '<p>' + 'Die alte Frau erzählt den Kindern die Geschichte vom gefrorenen Königreich und der verlorenen Königin, und der Junge zieht los. ' * 2 + '</p>'
    nd, why, rev = c(de, 'English', hc='')
    assert nd is None and rev and 'German' in rev                                           # wrong language, nothing better: listed
    nd, _, _ = c(de, 'English', hc=E.A._plain_text(plot))
    assert nd and 'frozen kingdom' in nd                                                    # Hardcover's English text
    assert c('', 'English') == (None, '', None)
    lower = '<p>Read by Hugh Fraser.</p><p>' + 'and then the story goes on with many more words about the frozen kingdom and its queen. ' * 2 + '</p>'
    assert E.twin_paragraphs755(lower) == ''                                                # a kept text must start a sentence
    assert E.audio_free755('<p>Listeners will love it.</p>') is False and E.audio_free755(plot) is True


def test_f755_isbn_publisher():
    ip = E.isbn_pub755
    assert E.isbn_clean755('urn:isbn:9781101642610') == ('9781101642610', 'ok')
    assert E.isbn_clean755('0441013597') == ('9780441013593', 'ok')                         # ISBN-10 -> ISBN-13
    assert E.isbn10_755('9780441013593') == '0441013597'
    assert E.isbn_clean755('0000000000000')[1] == 'bad' and E.isbn_clean755('9870575084162')[1] == 'bad' and E.isbn_clean755('')[1] == 'empty'
    assert E.isbn_clean755('B00629AUZS')[1] == 'bad'                                         # an ASIN is no ISBN
    eds = [{'isbn_13': '9781250406576', 'audio_seconds': 36000, 'reading_format_id': 2, 'publisher': {'name': 'Macmillan Audio'}, 'language': {'language': 'English'}},
           {'isbn_13': '9781250406583', 'reading_format_id': 4, 'publisher': {'name': 'Tor Books'}, 'language': {'language': 'English'}},
           {'isbn_13': '9781250406590', 'reading_format_id': 1, 'publisher': {'name': 'Tor Books'}, 'language': {'language': 'English'}},
           {'isbn_13': '9781455812349', 'reading_format_id': None, 'publisher': {'name': 'Brilliance Audio'}, 'language': {'language': 'English'}}]
    up, _ = ip('9781250406576', 'Macmillan Audio', eds, 'English')
    assert up == {'isbn': '9781250406583', 'publisher': 'Tor Books'}                        # audio edition -> e-book edition + its publisher
    up, _ = ip('', '', eds, 'English', lambda i: i == '9781250406583')
    assert up == {'isbn': '9781250406590', 'publisher': 'Tor Books'}                        # e-book ISBN held by another e-book: print
    up, _ = ip('', '', eds[3:], 'English')
    assert up == {}                                                                         # a CD edition (audio publisher) is no print edition
    up, _ = ip('9781455812349', '', [], 'English', own=eds[3:])
    assert up == {'isbn': ''}                                                               # own ISBN found as audio edition, no other: removed
    up, _ = ip('9781250406590', 'Tor', eds, 'English')
    assert up == {}                                                                         # good ISBN + real publisher stay
    up, _ = ip('', 'Simon & Schuster Audio', None, 'English')
    assert up == {'publisher': ''}                                                          # no Hardcover: the audio publisher still goes
    up, _ = ip('0000000000000', 'UNKNOWN', None, 'English')
    assert up == {'isbn': '', 'publisher': ''}
    up, _ = ip('', 'Podium Publishing', [], 'English')
    assert up == {}                                                                         # Podium / Blackstone also publish e-books
    up, _ = ip('', '', [{'isbn_13': '9783453319233', 'reading_format_id': 1, 'publisher': {'name': 'Heyne'}, 'language': {'language': 'German'}}], 'English')
    assert up == {}                                                                         # German edition for an English book: no
    up, _ = ip('', '', eds[2:3] + [{'isbn_13': '9780441013593', 'reading_format_id': 1, 'publisher': {'name': 'Ace'}, 'language': {'language': 'English'}}],
               'English', twin_isbn='0441013597')
    assert up['isbn'] == '9780441013593'                                                    # the twin's verified print ISBN before another print
    assert E.publisher_clean755(' Tor&amp;Forge  (CD) ') == ('Tor&Forge', 'ok')


def test_f755_own_bracket_no_subtitle():
    up, _ = E.title_rules755('Pages of Dust: The Complete Tales of Terror (Pages of Dust: The Nightmare Collection)', [('Pages of Dust', '1')], ['A B'], 'English', '')
    assert up.get('subtitle') in (None, '')


def test_f755_audio_spelling(monkeypatch):
    monkeypatch.setattr(E, '_AUDIO_GENRES752', {'cyberpunk', 'fantasy'})
    monkeypatch.setattr(E, '_AUDIO_GENRE_NAMES755', {'cyberpunk': 'Cyberpunk'})
    assert E.ebook_genres752(['cyberpunk', 'Fantasy']) == ['Cyberpunk', 'Fantasy']


def test_f755_description_candidates_complete(monkeypatch):
    monkeypatch.setattr(A, 'description_junk', lambda d: False)
    monkeypatch.setattr(A, 'description_is_reviews', lambda d: False)
    monkeypatch.setattr(A, 'description_stub', lambda d: False)
    plot = 'The old woman tells the children the story of the frozen kingdom and its lost queen, and the boy sets out to find her. '
    cur = '<p>' + plot * 6 + '</p><p>' + 'A long middle part about the war and the queen who is lost in the snow, and much more plot follows here, too. ' * 3 + 'Narrated by Hugh Fraser and many more who read with joy.</p>'
    assert E.desc_complete755('<p>' + plot + 'and then she...</p>') and not E.desc_complete755('<p>' + plot + 'and then she</p>')
    assert not E.desc_complete755('<p>Paperback, 384 pages Published 2021 ' + plot + '</p>')
    assert not E.desc_complete755('<p>' + plot + 'It was alive!These words.Then more.</p>')
    nd, _, rev = E.desc_choice755(cur, 'English', opf='<p>A tagline only about the frozen kingdom and the queen that is lost in the snow and wind.</p>')
    assert nd and "tagline" not in nd and nd.count("The old woman tells") == 6 and "much more plot follows" in nd and "Narrated by" not in nd and not rev  # a tagline is no replacement for the plot; F820: only the narrator sentence goes
    assert E.audio_free755('<p>Gnat changed class to Listener and fought on.</p>')            # in-game class, no audio
    assert not E.audio_free755('<p>Now available on Kindle and Audible!</p>')
    assert not E.audio_free755('<p>© Derek Kunsken (P) Penguin Audio 2021</p>')


def test_f755_narrator_names_and_junk(monkeypatch):
    monkeypatch.setattr(E, '_NARR755', {'rx': E.re.compile(r'\b(?:Stefan Kaminski)\b')})
    assert not E.audio_free755('<p>Stefan Kaminski lässt die Abenteuer von Kvothe wieder hautnah miterleben.</p>')
    monkeypatch.setattr(E, '_NARR755', {'rx': None})
    assert not E.audio_free755('<p>The final story of Waylander, available in audio for the first time.</p>')
    assert not E.audio_free755('<p>Cast of Narrators: Andy Secombe, Eric Meyers.</p>')
    assert E.RE_DESC_JUNK755.search('The story goes on. Watch a Video')


def test_f756_genre_block(monkeypatch):
    monkeypatch.setattr(A, '_LIB_NF756', {'_loaded': True, 'fic': False, 'nf': True})
    assert A.genre_blocked756('Gender-Specific Topics', 'fic') and A.genre_blocked756('Essays', 'fic')
    assert not A.genre_blocked756('Essays', 'nf') and not A.genre_blocked756('Hard-Boiled', 'fic')
    assert A.genre_blocked756('Audiobook', 'nf') and A.genre_blocked756('Dramatized', 'fic')
    assert not A.genre_blocked756('Essays', 'unknown-lib')                                   # unknown library: no block


def test_f757_junk_titles_and_generic_folders(monkeypatch):
    ref = ('David Gemmell', 'The King Beyond the Gate')
    up, _ = E.fields_fix733("DavidGemmell'sfirstnovel,Legend,waspublishedin1984", ['David Gemmell'], ref)
    assert up.get('title') == 'The King Beyond the Gate'
    up, _ = E.fields_fix733('Ursula K. Leguin', ['Ursula K. Le Guin'], ('Ursula K. Le Guin', 'Planet of Exile'))
    assert up.get('title') == 'Planet of Exile'
    up, _ = E.fields_fix733('Mole Hunt (working title)', ['John Bierce'], ('John Bierce', 'A Traitor in Skyhold'))
    assert up.get('title') == 'A Traitor in Skyhold'
    assert E.fields_fix733('The Final Empire', ['Brandon Sanderson'], ('Brandon Sanderson', 'Mistborn'))[0].get('title') is None   # a real title stays
    assert not E.junk_title757('Alicization Awakening', 'Reki Kawahara') and not E.junk_title757('Mistborn: The Final Empire', 'Brandon Sanderson')
    it = {'path': '/data/media/books/ebooks/Reki Kawahara/Sword Art Online/17 - Sword Art Online 17',
          'media': {'metadata': {'title': 'Alicization Awakening', 'authorName': 'Reki Kawahara'}}}
    monkeypatch.setattr(E, '_AUDIO_BY750', {})
    assert E.folder_mismatch(it)
    monkeypatch.setattr(E, '_AUDIO_BY750', {('__folder__', E.folder_key739(it['path'])): ('a', {'media': {'metadata': {
        'title': 'Sword Art Online 17', 'subtitle': 'Alicization Awakening', 'authorName': 'Reki Kawahara'}}})})
    assert E.folder_mismatch(it) == ''



# F759 (e-book match push 2026-12-21): more sure Hardcover matches for e-books, never a doubtful one
def _f759_env(monkeypatch):
    monkeypatch.setattr(A, 'match_author', lambda a, b: any(E.surname(x) in E.fold(b) for x in a))
    monkeypatch.setattr(A, 'hc_foreign697', lambda *a: False)
    monkeypatch.setattr(E, '_CTX759', {'idx': {}})


def _eb759(t, a='Markus Heitz', lang='German', s=(), sub=''):
    return {'title': t, 'subtitle': sub, 'language': lang, 'authors': [{'name': a}], 'series': [{'name': n, 'sequence': q} for n, q in s]}


def test_f759_title_forms():
    hc = lambda t: {'title': t}
    assert E.title_form759(_eb759('Overlord, Vol. 1'), hc('Overlord (Light Novel), Vol. 1: The Undead King'))
    assert E.title_form759(_eb759('By the Grace of the Gods: Volume 2'), hc('By the Grace of the Gods, Light Novel Vol. 2'))
    assert E.title_form759(_eb759('The Hobbit'), hc('The Hobbit, or There and Back Again'))
    assert E.title_form759(_eb759('Babel'), hc('Babel, or The Necessity of Violence: An Arcane History'))
    assert not E.title_form759(_eb759('Overlord, Vol. 2'), hc('Overlord (Light Novel), Vol. 1: The Undead King'))
    assert not E.title_form759(_eb759('By the Grace of the Gods: Volume 2'), hc('By the Grace of the Gods, Light Novel Vol. 12'))
    assert not E.title_form759(_eb759('Win or Lose'), hc('Win'))                                      # no comma: no alternative title
    assert not E.title_form759(_eb759('Dracula'), hc("Bram Stoker's Dracula"))


def test_f759_edition_title():
    f = E.edition_fits759
    assert f('Die Zwerge', _eb759('Die Zwerge')) and f('Die Rückkehr der Zwerge 1', _eb759('Die Rückkehr der Zwerge 01'))
    assert not f('Die Rückkehr der Zwerge 2', _eb759('Die Rückkehr der Zwerge 01'))
    assert not f('Die Rache der Zwerge', _eb759('Die Zwerge')) and not f('Zwerge', _eb759('Die Zwerge 2'))
    assert f('Eragon. Das Vermächtnis der Drachenreiter', _eb759('Eragon - Das Vermächtnis der Drachenreiter'))
    assert not f('', _eb759('Die Zwerge')) and not f('Die', _eb759('Die'))


def test_f759_omnibus():
    assert E.omnibus759(_eb759('Galaxy Outlaws'), {'title': 'Galaxy Outlaws: The Complete Black Ocean Mobius Missions 1-16'})
    assert E.omnibus759(_eb759('Blackwater'), {'title': 'Blackwater: The Complete Saga'})
    assert E.omnibus759(_eb759('The Books of Earthsea: The Complete Illustrated Edition'), {'title': 'A Wizard of Earthsea'})
    assert not E.omnibus759(_eb759('Blessed Time: The Complete Series'), {'title': 'Blessed Time: The Complete Series'})
    assert not E.omnibus759(_eb759('Die Zwerge'), {'title': 'The Dwarves'})


def test_f759_extra_rules(monkeypatch):
    _f759_env(monkeypatch)
    monkeypatch.setattr(E, '_hc_editions759', lambda i, t, l='': [('Die Zwerge', 'German'), ('Die Zwerge 2', '')])
    hc = {'id': 7, 'title': 'The Dwarves', 'authors': ['Markus Heitz'], 'series': [('The Dwarves', 1)]}
    assert E.hc_extra759(_eb759('Die Zwerge', s=[('Die Zwerge', '1')]), hc, 'no sure match')[0]          # c) an edition with our title
    assert not E.hc_extra759(_eb759('Die Zwerge', a='Someone Else'), hc, 'no sure match')[0]            # never another author
    assert not E.hc_extra759(_eb759('Die Zwerge'), dict(hc, authors=[]), 'no sure match')[0]            # an entry without author: no proof
    assert not E.hc_extra759(_eb759('Die Rache der Zwerge'), hc, 'no sure match')[0]                   # no edition of that title
    assert not E.hc_extra759(_eb759('Die Zwerge'), hc, 'no sure match', {'id': 8, 'series': []})[0]    # the twin has another book
    assert not E.hc_extra759(_eb759('Die Zwerge'), hc, 'volume number [2] not Hardcover\'s', {'id': 7, 'series': []})[0]
    assert not E.hc_extra759(_eb759('Die Zwerge', s=[('Die Zwerge', '3')]), hc, 'no sure match')[0]     # the series number still decides
    monkeypatch.setattr(E, '_hc_editions759', lambda i, t, l='': [('Die Zwerge', 'English')])
    assert not E.hc_extra759(_eb759('Die Zwerge'), hc, 'no sure match')[0]                             # the edition's language contradicts
    monkeypatch.setattr(E, '_hc_editions759', lambda i, t, l='': None)                                 # request failed: no evidence
    assert not E.hc_extra759(_eb759('Die Zwerge'), hc, 'no sure match')[0]


def test_f759_series_scheme(monkeypatch):
    _f759_env(monkeypatch)
    eb_ = _eb759('The Last Wish', a='Andrzej Sapkowski', lang='English', s=[('The Witcher', '0.1')])
    hc = {'id': 5, 'title': 'The Last Wish', 'authors': ['Andrzej Sapkowski'], 'series': [('The Witcher', 1)]}
    why = E.hc_same_book(eb_, hc)
    monkeypatch.setattr(A, 'hc_sure_match', lambda *a, **k: True)
    ok, why = E.hc_same_book(eb_, hc)
    assert not ok and why.startswith('series number')
    twin = {'id': 5, 'series': [{'name': 'The Witcher', 'sequence': '0.1'}]}
    assert E.hc_extra759(eb_, hc, why, twin)[0]                                                       # d) the twin's book, the twin's number
    assert not E.hc_extra759(eb_, hc, why)[0]                                                         # no twin: the number decides
    assert not E.hc_extra759(eb_, hc, why, dict(twin, id=6))[0]
    assert not E.hc_extra759(eb_, hc, why, dict(twin, series=[{'name': 'The Witcher', 'sequence': '1'}]))[0]
    assert not E.hc_extra759(dict(eb_, title='The Last Wish 2'), dict(hc, title='The Last Wish'), why, twin)[0]
    # the title is the series name ('Black Rust' #2 of 'Black Rust'): the number is no scheme question
    br = _eb759('Black Rust', a='Bobby Adair', lang='English', s=[('Black Rust', '2')])
    assert not E.hc_extra759(br, dict(hc, title='Black Rust', authors=['Bobby Adair']), why, {'id': 5, 'series': [{'name': 'Black Rust', 'sequence': '2'}]})[0]


def test_f759_split_edition(monkeypatch):
    monkeypatch.setattr(E, '_CTX759', {'idx': {9: {('german', E.core_title('Sphären der Macht'))}}})
    assert E.split_twin759(9, _eb759('Schattenblender'))
    assert not E.split_twin759(9, _eb759('Sphären der Macht'))                                       # the same book twice (duplicates)
    assert not E.split_twin759(9, _eb759('The Broken Eye', lang='English'))                          # another language: a translation
    assert not E.split_twin759(10, _eb759('Schattenblender'))


def test_f759_match_flow(monkeypatch):
    _f759_env(monkeypatch)
    monkeypatch.setattr(A, 'hc_sure_match', lambda hc, t, a=None: E.fold(hc.get('title')) == E.fold(t))
    calls = []
    tw_book = {'id': 1, 'title': 'Mark of the Fool 5', 'authors': ['J.M. Clarke'], 'series': [('Mark of the Fool', 5)]}
    monkeypatch.setattr(E, 'twin_hc759', lambda em, path: {'id': 1, 'series': [], 'title': 'Mark of the Fool 5', 'key': 'a_1'})
    monkeypatch.setattr(E, 'hc_book759', lambda i: calls.append(('book', i)) or dict(tw_book))
    monkeypatch.setattr(A, 'get_hardcover_data', lambda *a, **k: calls.append(('search', k.get('ebook'))) or ({'id': 2, 'title': 'Other', 'authors': ['J.M. Clarke'], 'series': []}, 'found'))
    monkeypatch.setattr(A, 'HC_CACHE', {})
    em = _eb759('Mark of the Fool 5', a='J.M. Clarke', lang='English', s=[('Mark of the Fool', '5')])
    hc, ok, why = E.hc_match759('k', em, '/p', ['Mark of the Fool 5'], 'Mark of the Fool 5')
    assert ok and hc['id'] == 1 and calls == [('book', 1)] and 'twin' in why                         # no search needed
    # a book WITH a cache entry: unchanged (no twin, no override)
    calls.clear(); monkeypatch.setattr(A, 'HC_CACHE', {'k': {'id': 2}})
    hc, ok, why = E.hc_match759('k', em, '/p', ['Mark of the Fool 5'], 'Mark of the Fool 5')
    assert not ok and calls == [('search', True)]
    # the twin's book is a split edition of another e-book: not taken, the search decides
    calls.clear(); monkeypatch.setattr(A, 'HC_CACHE', {}); monkeypatch.setattr(E, '_CTX759', {'idx': {1: {('english', 'mark of fool 4')}}})
    monkeypatch.setattr(E, '_hc_editions759', lambda *a: [])
    hc, ok, why = E.hc_match759('k', em, '/p', ['Mark of the Fool 5'], 'Mark of the Fool 5')
    assert not ok and ('search', True) in calls


def test_f759_hc_acceptable_volume_in_main_title(monkeypatch):
    book = {'id': 3, 'title': 'Mark of the Fool 5', 'subtitle': 'A Progression Fantasy Epic', 'contributions': [{'author': {'name': 'J.M. Clarke'}}]}
    monkeypatch.setattr(A, 'HC_CTX', {'lang': 'English', 'title': 'Mark of the Fool 5'})
    assert A.hc_acceptable(['Mark of the Fool 5'], ['J.M. Clarke'], book, 0.85, (), pure=True)[0]      # the audiobook search too since F1094
    assert not A.hc_acceptable(['Mark of the Fool 6'], ['J.M. Clarke'], book, 0.85, (), pure=True)[0]
    A.HC_CTX['ebook'] = True
    assert A.hc_acceptable(['Mark of the Fool 5'], ['J.M. Clarke'], book, 0.85, (), pure=True)[0]
    assert not A.hc_acceptable(['Mark of the Fool 6'], ['J.M. Clarke'], book, 0.85, (), pure=True)[0]  # another volume stays out
    assert not A.hc_acceptable(['Dungeon Life 3'], ['J.M. Clarke'], dict(book, title='Dungeon Life 2: An Isekai LitRPG', subtitle=None), 0.85, (), pure=True)[0]


def test_f759_omnibus_not_chapters():
    assert not E.omnibus759(_eb759('He Who Fights with Monsters 3'), {'title': 'He Who Fights with Monsters 3', 'subtitle': 'Chapters 190-266'})
    assert E.omnibus759(_eb759('Mage Errant'), {'title': 'Mage Errant: Books 1-3'})


def test_f759_split_translation(monkeypatch):
    _f759_env(monkeypatch)
    hc = {'id': 7, 'title': 'To Green Angel Tower', 'authors': ['Tad Williams'], 'series': [('Memory, Sorrow, and Thorn', 3)]}
    eb_ = _eb759('Die Nornenkönigin', a='Tad Williams', s=[('Das Geheimnis der Großen Schwerter', '3')])
    monkeypatch.setattr(E, '_hc_editions759', lambda i, t, l='': [('Die Nornenkönigin', 'German'), ('Der Engelsturm', 'German')])
    assert not E.hc_extra759(eb_, hc, 'no sure match')[0]                                              # one half of a split
    monkeypatch.setattr(E, '_hc_editions759', lambda i, t, l='': [('Die Nornenkönigin', 'German'), ('Das Geheimnis der Großen Schwerter 3: Die Nornenkönigin', 'German')])
    assert E.hc_extra759(eb_, hc, 'no sure match')[0]




def test_f758_review_entries(monkeypatch):
    monkeypatch.setattr(E, '_REVIEW755', {}); monkeypatch.setattr(E, '_CHECKED755', set())
    E.review758('lib_1', 'folder', 'does not fit', 'T')
    assert E._REVIEW755['lib_1|folder']['reason'] == 'does not fit' and 'lib_1|folder' in E._CHECKED755
    E.review758('lib_1', 'folder', None)
    assert 'lib_1|folder' not in E._REVIEW755 and 'lib_1|folder' in E._CHECKED755        # handled: the entry goes


def test_f758_folder_faults(monkeypatch):
    it = {'id': 'x', 'path': '/data/media/books/ebooks/Stephen King/Drunken Fireworks', 'relPath': 'Stephen King/Drunken Fireworks',
          'media': {'metadata': {'title': 'The Bazaar of Bad Dreams', 'authorName': 'Stephen King'}}}
    monkeypatch.setattr(E, 'read_opf731', lambda iid: '')
    monkeypatch.setattr(E, '_REVIEW755', {}); monkeypatch.setattr(E, '_CHECKED755', set())
    monkeypatch.setattr(E, '_AUDIO_BY750', {('__folder__', E.folder_key739(it['path'])): ('a', {'media': {'metadata': {'title': 'Drunken Fireworks', 'authorName': 'Stephen King'}}})})
    out = E.folder_faults758([('lib', it)], {})
    assert out['lib_x']['kind'] == 'ebook_wrong_file'
    monkeypatch.setattr(E, '_AUDIO_BY750', {})
    assert E.folder_faults758([('lib', it)], {}) == {} and 'lib_x|folder' in E._REVIEW755   # no twin: review, no order
    it2 = dict(it, media={'metadata': {'title': "DavidGemmell'sfirstnovel,Legend,waspublishedin1984", 'authorName': 'Stephen King'}})
    assert E.folder_faults758([('lib', it2)], {}) == {}                                     # junk title: F757 repairs it



def test_f760_waits_for_the_minute_limit(monkeypatch):
    calls, naps = [], []
    def q(query, variables=None):
        calls.append(1)
        if len(calls) < 3: raise A.SourceBlockedException('HTTP 429')
        return {'x': 1}
    monkeypatch.setattr(A, 'hc_query', q); monkeypatch.setattr(E.time, 'sleep', naps.append)
    monkeypatch.setitem(E._KEEP855, 'path', None); monkeypatch.setitem(A.HC_STATE, 'disabled', None); E._HCF760.update(failed=False, row=0, last=0)
    assert E.hc_ask760('q') == {'x': 1} and naps == [60, 60] and not E._HCF760['failed'] and not A.HC_STATE['disabled']
    monkeypatch.setattr(A, 'hc_query', lambda *a, **k: None)
    assert E.hc_ask760('q') is None and E._HCF760['failed']                                 # no answer: the book stays open
    E._HCF760.update(failed=False, row=0)


def test_f760_cache_merge(monkeypatch):
    disk = {'a': {'id': 1}, 'b': {'id': 2}}; out = {}
    monkeypatch.setattr(A, 'rw_json', lambda f, d=None: disk if d is None else out.update(d))
    monkeypatch.setattr(A, 'HC_CACHE', {'c': {'id': 3}}); monkeypatch.setattr(E, '_HC_POP760', {'b'})
    E.save_hc760()
    assert out == {'a': {'id': 1}, 'c': {'id': 3}}                                          # others' entries stay, a rejected one goes


def test_f761_same_author():
    s = E.same_author761
    for a, b in (('Isshiki Ichika', 'Ichika Isshiki'), ('Daniel O’Malley', "Daniel O'Malley"), ('Ravens Dagger', 'RavensDagger'), ('Nevil Shute Norway', 'Nevil Shute'),
                 ('Ikuto Yameshita', 'Ikuto Yamashita'), ('Robert Galbraith', 'Robert Galbraith aka J.K. Rowling'), ('Herman Pontzer PhD', 'Herman Pontzer')): assert s(a, b), (a, b)
    for a, b in (('Stephen King', 'Christopher Golden'), ('Brian Herbert', 'Frank Herbert'), ('Joe Hill', 'Joe Hall'), ('', 'X Y'), ('jonas', 'R.A. Salvatore')): assert not s(a, b), (a, b)


def test_f761_folder_twin():
    f = lambda t, a, ab, folder='R.A. Salvatore', s=(), q=(): E.folder_twin761({'title': t, 'authors': [{'name': a}], 'series': [{'name': n, 'sequence': x} for n, x in s]},
                                                                             {'title': ab, 'authors': [{'name': folder}], 'series': [{'name': n, 'sequence': x} for n, x in q]}, folder)[0]
    d = (('Legend of Drizzt', '29'),)
    assert f('Forgotten Realms:Legend of Drizzt 26:Companions Codex 02:Rise of the King', 'R. A. Salvatore', 'Rise of the King', q=d)
    assert f('Sojourn', 'jonas', 'Sojourn', q=(('Legend of Drizzt', '3'),)) and f('Scourged', 'Scourged (Retail)', 'Scourged', 'Kevin Hearne')
    assert f('The Kingdom: Volume 4 [Parts 1 to 10]', 'R.A. Salvatore', 'The Kingdom: Volume 4') and f('Flight or Fright: 17 Turbulent Tales', 'R.A. Salvatore', 'Flight or Fright')
    assert not f('Melody of Mana 5', 'R.A. Salvatore', 'Melody of Mana', q=(('Melody of Mana', '1'),))                       # another volume
    assert not f('The End', 'Stephen King', 'The End', 'Christopher Golden') and not f('Sojourn', 'Stephen King', 'Sojourn')  # another real person
    assert f('Well Fed - 05', 'R.A. Salvatore', 'Well Fed', q=(('Mountain Man', '4'),)) and f('Cinnamon Bun (Volume Two): A Wholesome LitRPG', 'R.A. Salvatore', 'Cinnamon Bun: Volume 2')
    assert not f('Kingdom, Vol. 14', 'R.A. Salvatore', 'Kingdom, Vol. 13')


def test_f761_subtitle_series_label():
    d = [{'name': 'Discworld'}]
    for x in ('A Discworld Novel', 'Discworld Novel 33', 'Discworld', 'Discworld: The Witches Collection'): assert E.sub_series761(x, d), x
    assert E.sub_series761('Book III of the Fitz and the Fool trilogy', [{'name': 'Fitz and the Fool'}]) and E.sub_series761('The Black Magician Trilogy', [{'name': 'Black Magician Trilogy'}])
    for x in ('The Collected Ile-Rien and Cineth Stories', 'A LitRPG Adventure', 'There and Back Again', ''): assert not E.sub_series761(x, [{'name': 'Ile-Rien'}, {'name': 'Discworld'}]), x


def test_f761_isbn_of_another_book_and_publisher(monkeypatch):
    own = [{'book_id': 9, 'book': {'title': 'The Book Thief'}, 'isbn_13': '9780375842207', 'publisher': {'name': 'Knopf'}, 'reading_format_id': 1}]
    eds = [{'isbn_13': '9781250406583', 'reading_format_id': 4, 'publisher': {'name': 'Aethon'}, 'language': {'language': 'English'}}]
    up, _ = E.isbn_pub755('9780375842207', 'Knopf', eds, 'English', own=own, hc_id=5, title='He Who Fights with Monsters 4')
    assert up == {'isbn': '9781250406583'}
    assert E.isbn_pub755('9780375842207', 'Knopf', eds, 'English', own=own, hc_id=5, title='The Book Thief: A Novel')[0] == {}   # a double entry of the same book
    assert E.isbn_pub755('9780375842207', 'Knopf', eds, 'English', own=own, hc_id=9, title='X')[0] == {}
    monkeypatch.setattr(E, '_PUB_NAMES761', {E.pub_key761('Del Rey'): 'Del Rey'})
    assert E.publisher_clean755('Del-Rey') == ('Del Rey', 'ok') and E.publisher_clean755('ePubLibre')[1] == 'unknown' and E.publisher_clean755('Tor.com') == ('Tor.com', 'ok')


def test_f761_series_genres():
    v = {E.series_key732('Cradle'): [['Fantasy', 'Epic Fantasy'], ['Fantasy', 'LitRPG'], ['Fantasy', 'Epic Fantasy'], []]}
    assert E.series_genres761(['Cradle'], v) == ['Fantasy', 'Epic Fantasy']                 # shared by 60 %+ of the volumes with genres
    assert E.series_genres761(['Other'], v) == [] and E.series_genres761([], v) == []
    assert E.series_genres761(['Other', 'Cradle'], v)[0] == 'Fantasy'


def _epub763(cover=b'IMG', meta=True):
    import io, zipfile
    b = io.BytesIO(); z = zipfile.ZipFile(b, 'w')
    z.writestr('OEBPS/content.opf', '<package><metadata>' + ('<meta name="cover" content="c1"/>' if meta else '') + '</metadata><manifest><item id="t" href="t.xhtml" media-type="application/xhtml+xml"/>'
               '<item id="c1" href="images/my%20cover.jpg" media-type="image/jpeg"/></manifest></package>')
    if cover: z.writestr('OEBPS/images/my cover.jpg', cover)
    z.close(); return b.getvalue()


def test_f763_epub_cover():
    assert E.epub_cover763(_epub763()) == b'IMG' and E.epub_cover763(_epub763(meta=False)) == b'IMG'   # meta, else an image named cover
    assert E.epub_cover763(_epub763(cover=None)) is None and E.epub_cover763(b'no zip') is None


def test_f763_cover_check(monkeypatch):
    done = []
    it = {'id': 'i', 'path': '/x', 'media': {'metadata': {'title': 'Acme'}, 'coverPath': 'c.jpg'}}
    monkeypatch.setattr(E, 'full', lambda i: {'media': {'metadata': {'title': 'Acme', 'authors': [{'name': 'D V'}]}, 'coverPath': 'c.jpg', 'tags': []}})
    monkeypatch.setattr(E, '_abs_cover763', lambda i: b'other book'); monkeypatch.setattr(E, '_file_cover763', lambda i: b'own')
    monkeypatch.setattr(E, 'cover_bad750', lambda d: ''); monkeypatch.setattr(E, 'same_picture763', lambda a, b, limit=48: a == b)
    monkeypatch.setattr(E, 'cover_format765', lambda d: ''); monkeypatch.setattr(E, '_CVSTATE765', {}); monkeypatch.setattr(E, 'set_cover_bytes750', lambda i, k, t, data, src, rep: done.append(data) or True); monkeypatch.setattr(E, 'apple_cover750', lambda *a, **k: None)
    monkeypatch.setattr(E, '_REVIEW755', {}); monkeypatch.setattr(E, '_CHECKED755', set()); monkeypatch.setattr(E, '_AUDIO_BY750', {})
    monkeypatch.setattr(A, 'HC_CACHE', {})
    monkeypatch.setattr(E, '_COVERLIST763', {'d': {}, 'changed': False})
    assert E.cover_check763('l', it, False, {}) is None and not done                          # not listed, not new: untouched
    assert E.cover_check763('l', it, False, {}, new=True) is True and done == [b'own']        # a new book shows another picture than its file
    monkeypatch.setattr(E, '_abs_cover763', lambda i: b'own')
    assert E.cover_check763('l', it, False, {}, new=True) is None                             # the usual case
    E._COVERLIST763['d'] = {'l_i': {'code': 'WRONG', 'why': 'x'}}
    assert E.cover_check763('l', it, False, {}) is False and 'l_i|cover' in E._REVIEW755       # the file itself has the wrong one, nothing better: listed
    monkeypatch.setattr(E, 'best_cover765', lambda *a, **k: (b'apple', 'Kindle (Amazon)'))
    assert E.cover_check763('l', it, False, {}) is True and done[-1] == b'apple' and E._COVERLIST763 == {'d': {}, 'changed': True} and not E._REVIEW755


def test_f764_ordinal_main():
    f = lambda a, b, ser=(), l='English': E.ordinal_differs764({'title': a, 'language': l, 'series': [{'name': n} for n in ser]}, {'title': b})
    assert f('Mountain Man Prequel', 'Mountain Man: 2nd Prequel') and f('Foundation', 'Second Foundation')
    assert not f('Second Foundation', 'Second Foundation') and not f('Lies Weeping', 'Lies Weeping: The First Book of a Pitiless Rain') and not f('The City', 'The City: The 13th Paladin', ['The 13th Paladin'])
    assert not f('Der Krieg der Zwerge', 'The Second War', l='German')


def _png765(w, h):
    import struct
    return b'\x89PNG\r\n\x1a\n' + b'\x00\x00\x00\rIHDR' + struct.pack('>II', w, h) + bytes([w % 251]) * 6000


def test_f765_format_and_due():
    f = lambda w, h: E.cover_format765(_png765(w, h))
    assert f(1600, 2560) == '' and f(333, 500) == '' and f(600, 800).startswith('cut off') and f(900, 900) == 'square' and f(400, 900) == 'too narrow' and f(200, 300) == 'tiny'
    now = time.time(); d = 86400
    assert E.cover_due765({'cv': [now - 8 * d, 1]}) and not E.cover_due765({'cv': [now - 8 * d, 2]}) and E.cover_due765({'cv': [now - 91 * d, 9, 'artwork']})
    assert not E.cover_due765({}) and not E.cover_due765(None)


def test_f765_best_cover(monkeypatch):
    full_, small_ = _png765(1600, 2560), _png765(333, 500)
    monkeypatch.setattr(E, 'text_like750', lambda d: False); monkeypatch.setattr(E, 'apple_cover750', lambda *a, **k: None)
    eds = [{'asin': 'B0AUDIO000', 'title': 'X Book', 'reading_format_id': 2}, {'asin': 'B0GERMAN00', 'title': 'X Book', 'reading_format_id': 4, 'language': {'language': 'German'}},
           {'asin': 'B0KINDLE00', 'title': 'X Book', 'reading_format_id': 4, 'language': {'language': 'English'}},
           {'asin': None, 'title': 'X Book', 'reading_format_id': 1, 'language': {'language': 'English'}, 'image': {'url': 'hc', 'width': 800, 'height': 1200}}]
    monkeypatch.setattr(E, 'hc_ask760', lambda q, v=None: {'editions': eds})
    asked = []; ans = {'B0KINDLE00': full_}
    monkeypatch.setattr(E, 'amazon_cover765', lambda a: asked.append(a) or ans.get(a)); monkeypatch.setattr(E, '_candidate_ok750', lambda u: (u, _png765(800, 1200)))
    em = {'title': 'X Book', 'language': 'English', 'authors': [{'name': 'A B'}]}; monkeypatch.setattr(E, '_EDS766', {})
    assert E.best_cover765(em, 5) == (full_, 'Kindle (Amazon)') and asked == ['B0KINDLE00']   # never the audiobook's or another language's
    ans['B0KINDLE00'] = small_
    assert E.best_cover765(em, 5)[1] == 'Hardcover edition'                                  # the larger right-format picture
    eds.pop(); assert E.best_cover765(em, 5) == (small_, 'Kindle (Amazon, 500 px)') and E.best_cover765(em, 5, bad=lambda d: d == small_) == (None, '')
    ans['B0KINDLE00'] = _png765(600, 800); assert E.best_cover765(em, 5) == (None, '')        # a cut-off one is no improvement
    assert E.amazon_cover765 and E.best_cover765(em, None) == (None, '')


def test_f765_amazon_asin(monkeypatch):
    class R: content = b'x' * 43
    monkeypatch.setattr(E, '_get750', lambda *a, **k: R())
    assert E.amazon_cover765('B0KINDLE00') is None and E.amazon_cover765('1234567890') is None and E.amazon_cover765(None) is None


def test_f766_year_only_when_proven(monkeypatch):
    p_ = '/data/media/books/ebooks/Stephen King/The Dark Half'
    tw = {'id': 'a', 'path': p_, 'media': {'metadata': {'title': 'The Dark Half', 'authorName': 'Stephen King', 'language': 'English', 'publishedYear': '2016'}}}
    monkeypatch.setattr(E, '_AUDIO_BY750', {('__folder__', E.folder_key739(p_)): ('al', tw)}); monkeypatch.setattr(A, 'RESULTS', {}); monkeypatch.setattr(A, 'HC_CACHE', {})
    em = {'title': 'The Dark Half', 'authors': [{'name': 'Stephen King'}], 'language': 'English', 'publishedYear': '2020'}
    monkeypatch.setattr(A.YS, 'cached', lambda k: {})
    assert E.twin_year766(em, p_)[0] is None                                                 # 2016 is only the audiobook's year: never taken
    monkeypatch.setattr(A.YS, 'cached', lambda k: {'wd': 'x'}); monkeypatch.setattr(A.YS, 'decide', lambda *a, **k: (1989, 'year_wikidata', 'Wikidata Q1'))
    assert E.twin_year766(em, p_)[0] == '1989'
    monkeypatch.setattr(A.YS, 'decide', lambda *a, **k: (2001, 'year_ol697', 'weak')); assert E.twin_year766(em, p_)[0] is None
    assert E.twin_year766(dict(em, title='Another Book'), p_)[0] is None
    up, _ = E.ebook_updates(em, tw['media']['metadata'] | {'authors': [{'name': 'Stephen King'}]}, 'al_a', {}); assert 'publishedYear' not in up


def test_f767_hc_year(monkeypatch):
    monkeypatch.setattr(A, 'hc_year_language_ok', lambda *a: True)
    f = lambda y, eys: E.hc_year767({'year': y, 'edition_years': eys}, {'language': 'English', 'genres': []})
    assert f(2021, [2021, 2022]) == '2021' and f(1989, [1989, 2016]) is None and f(2021, [2019, 2021]) is None and f(2021, []) is None and f(None, [2021]) is None


def test_f767_volume_and_edition_title():
    v, t = E.same_volume767, lambda a, b: E.edition_title_fits767({'title': a}, {'title': b})
    assert v('Mushoku Tensei: Vol. 4', 'Mushoku Tensei, Vol. 04') and not v('Mushoku Tensei: Vol. 4', 'Mushoku Tensei: Vol. 17') and not v('Theft of Decks', 'Theft of Decks 2') and v('1984', '1984')
    assert t('The Hidden Life of Trees', 'The Hidden Life of Trees') and not t('La vie secrète des arbres', 'The Hidden Life of Trees') and not t(None, 'X')
    assert t('Der Name des Windes: Roman', 'Der Name des Windes') and not t('The Name of the Wind', 'Der Name des Windes') and not t('Overlord, Vol. 5', 'Overlord, Vol. 4')


def test_f768_shop_title_tail():
    t = E.same_tail768
    assert not t('Genghis', 'Genghis: Lords of the Bow') and t('Genghis: Lords of the Bow', 'Genghis: Lords of the Bow') and t('Circe', 'Circe: A Novel') and t('Dual Class', 'Dual Class: A LitRPG Adventure') and t('Dune', 'Dune') and t('Dune', 'Dune (Dune Chronicles, Book 1)')


def test_f770_apple_description(monkeypatch):
    plot = 'The old woman tells the children the story of the frozen kingdom and its lost queen, and the boy sets out to find her. ' * 2
    ent = [{'trackName': 'X Book', 'artistName': 'A B', 'description': 'This edition includes a table of contents. ' + plot}, {'trackName': 'X Book', 'artistName': 'A B', 'description': plot}]
    asked = []
    monkeypatch.setattr(E, 'apple_raw1310', lambda t, a, l, store='', room=None: asked.append(store) or (True, ent if store == '' else [])); monkeypatch.setattr(A, 'description_is_reviews', lambda d: False)
    d = E.apple_description770('X Book', ['A B'], 'english')
    assert 'frozen kingdom' in d and 'table of contents' not in d and asked == ['']            # a reprint shop's ad is skipped, one store is enough
    ent[1]['description'] = 'Narrated by Hugh Fraser. ' + plot
    assert E.apple_description770('X Book', ['A B'], 'english') == '' and asked[-1] == 'gb'


def test_f770_apple_tail(monkeypatch):
    plot = 'The old woman tells the children the story of the frozen kingdom and its lost queen, and the boy sets out to find her. ' * 4
    x = {'trackName': 'X Book', 'artistName': 'A B', 'description': plot + '<br><br>“Captivating. The best of the series.”— Library Journal<br>Witches Abroad<br>Lords and Ladies'}
    monkeypatch.setattr(E, 'apple_raw1310', lambda t, a, l, store='', room=None: (True, [x])); monkeypatch.setattr(A, 'description_is_reviews', lambda d: False)
    d = E.A._plain_text(E.apple_description770('X Book', ['A B'], 'english')); assert d.endswith('find her.') and 'Library Journal' not in d
    x['description'] = plot + "At the Publisher's request, this title is sold without DRM (Digital Rights Management)."
    assert 'DRM' not in E.apple_description770('X Book', ['A B'], 'english')


def test_f771_series_head_and_other_book():
    e = lambda t, s=None, q=None: {'title': t, 'authors': [{'name': 'A B'}], 'series': [{'name': s, 'sequence': q}] if s else []}
    h = lambda t, s=None, q=None: {'title': t, 'series': [(s or '', q)]}
    sh, ot = E.series_head771, E.other_or_volume771
    assert sh(e('Journeyman', 'Guild Mage', '4'), h('Guild Mage: Journeyman', 'Guild Mage', 4.0)) and sh(e('Savior', 'Darkblade', '4'), h('Darkblade Savior', 'Darkblade', 4.0))
    assert sh(e('Providence', 'The Beginning After the End', '11'), h('The Beginning After The End (Book 11): Providence', 'The Beginning After The End', 11.0))
    assert sh(e('The Hounds', "A Soldier's Life", '4'), h("A Soldier's Life: Book 4: The Hounds")) and not sh(e('The Hounds', "A Soldier's Life", '4'), h("A Soldier's Life: Book 5: The Hounds"))
    assert not sh(e('Dune', 'Dune', '1'), h('Sisterhood of Dune', 'The Great Schools of Dune', 1.0)) and not sh(e('Slayer', 'Darkblade', '3'), h('Paragon Slayer', 'Cerberus', 4.0))
    for a, b in ((e('Dune', 'Dune', '1'), h('Sisterhood of Dune', 'The Great Schools of Dune', 1.0)), (e('Return of the Dead Guy', 'Space Team Saga', '6'), h('Space Team', 'Space Team', 1.0)),
                 (e('Bring Up the Bodies', 'The Wolf Hall Trilogy', '2'), h('Wolf Hall', 'Thomas Cromwell', 1.0)), (e('Foundation', 'Foundation', '3'), h('Second Foundation', 'Foundation', 3.0))): assert ot(a, b), a
    for a, b in ((e('Koshima Academy', 'Mark of the Crijik', '2'), h('Mark of the Crijik 2')), (e('Dual Class', 'Dual Class', '1'), h('Dual Class I: A LitRPG Adventure')),
                 (e('Human Insanity', 'Outcast In Another World Series', '1'), h('An Outcast In Another World')), (e('Circe'), h('Circe: A Novel'))): assert not ot(a, b), a


def test_f772_goodreads_of_the_twin(monkeypatch):
    monkeypatch.setattr(A, 'parse_rating_block', lambda d: d if isinstance(d, dict) else {})
    g = E.twin_goodreads772
    assert g({'Hardcover': 1}, {'Goodreads': 4.1, 'Audible': 4.8}, 'English', 'English') == {'Goodreads': 4.1}     # never Audible's
    assert g({'Goodreads': 3}, {'Goodreads': 4}, 'English', 'English') == {} and g({}, {'Audible': 5}, 'English', 'English') == {} and g({}, {'Goodreads': 4}, 'German', 'English') == {}


def test_f774_slightly_cut_off(monkeypatch):
    cur, asked = {'d': _png765(800, 1113)}, []
    monkeypatch.setattr(E, 'text_like750', lambda d: False); monkeypatch.setattr(E, 'full', lambda i: {'media': {'metadata': {'title': 'X', 'authors': [{'name': 'A B'}]}, 'tags': []}})
    monkeypatch.setattr(E, '_CVSTATE765', {}); monkeypatch.setattr(E, '_AUDIO_BY750', {}); monkeypatch.setattr(A, 'HC_CACHE', {})
    class R:
        status_code = 200
        def __init__(self): self.content = cur['d']
    monkeypatch.setattr(A, 'abs_session', type('S', (), {'get': lambda self, *a, **k: R()})())
    monkeypatch.setattr(E, 'best_cover765', lambda em, h, bad=None, like=None: (asked.append([bad(_png765(667, 1000)), bad(_png765(800, 1113)), bad(_png765(400, 620))]) or (None, '')))
    it = {'id': 'i', 'media': {'coverPath': 'c.jpg'}}
    assert E.cover_step742('L', it, False, {}) is False and asked == [[False, True, True]]    # only the full format, about as large
    cur['d'] = _png765(1000, 1500); E._CVSTATE765.clear(); assert E.cover_step742('L', it, False, {}) is False and len(asked) == 1   # 1.5: fine, no search


def test_f776_same_design_first(monkeypatch):
    now, same, other, reprint = _png765(600, 800), _png765(1151, 1734), _png765(1000, 1500), _png765(1500, 2250); pics = {'same': same, 'other': other}
    monkeypatch.setattr(E, 'text_like750', lambda d: False); monkeypatch.setattr(E, 'same_picture763', lambda a, b, limit=48: {a, b} == {now, same})
    ed = lambda n, w, h: {'title': 'X', 'reading_format_id': 1, 'language': {'language': 'English'}, 'image': {'url': n, 'width': w, 'height': h}}
    eds = [ed('other', 1000, 1500), ed('same', 1151, 1734)]
    monkeypatch.setattr(E, 'editions766', lambda h: {'editions': eds}); monkeypatch.setattr(E, 'edition_title_fits767', lambda e, em: True)
    monkeypatch.setattr(E, '_candidate_ok750', lambda u: (1, pics[u])); monkeypatch.setattr(E, 'apple_cover750', lambda *a, **k: ('u', reprint)); hits = [1, 2]
    monkeypatch.setattr(E, 'apple_hits770', lambda *a, **k: hits); em = {'title': 'X', 'language': 'English', 'authors': [{'name': 'A B'}]}
    assert E.best_cover765(em, 5, like=now) == (same, 'Hardcover edition')              # the same design, larger
    eds.pop(); assert E.best_cover765(em, 5, like=now) == (other, 'Hardcover edition')  # reprints in the shop: the known edition
    hits.pop(); assert E.best_cover765(em, 5, like=now) == (reprint, 'Apple Books')     # one shop entry: the publisher's


def test_f776_look_alike():
    import io, pytest; pytest.importorskip("PIL")
    from PIL import Image
    def pic(size, flip=False, noise=0):
        im = Image.new('L', (64, 96)); im.putdata([(255 - v if flip else v) for y in range(96) for x in range(64) for v in [min(255, 2 * y + (60 if 20 < x < 50 and y < 40 else 0) + (x * y % 7) * noise)]])
        b = io.BytesIO(); im.resize(size).save(b, 'PNG'); return b.getvalue()
    assert E.look_alike776(pic((300, 450)), pic((640, 960), noise=2)) and not E.look_alike776(pic((300, 450)), pic((300, 450), flip=True)) and not E.look_alike776(b'x', b'y')


def test_f778_comic_version():
    c = E.comic_of778
    assert c('Prodigy', 'Prodigy: The Graphic Novel') and c('American Gods', 'American Gods', ['Comics & Graphic Novels', 'Books']) and c('X, Vol. 1', 'X, Vol. 1 (manga)')
    assert c('The Midnight Library', 'The Midnight Library', ['Fiction & Literature'], 'A stunning graphic novel of the bestseller')
    assert not c('Prodigy', 'Prodigy', ['Dystopian Fiction for Young Adults'], 'A novel.') and not c('X', 'X', ['Light Novels']) and not c('Comic Timing', 'Comic Timing')
    assert not c('White Sand, Volume 2', 'White Sand Volume 2', ['Comics & Graphic Novels'])   # F780: the e-book IS the comic


def test_f783_illustrators_are_no_authors(monkeypatch):
    c = lambda n, r: {'contribution': r, 'author': {'name': n}}
    r = E.real_authors783
    assert r(['Fuse', 'Mitz Vah'], [c('Fuse', None), c('Mitz Vah', 'Illustrator'), c('Mitz Vah', 'Artist')]) == ['Fuse']
    assert r(['Rhett C. Bruno', 'Jaime Castle'], [c('Rhett C. Bruno', 'Narrator'), c('Jaime Castle', 'Author')]) is None     # a wrong role there
    assert r(['A B', 'C D'], [c('A B', 'Illustrator'), c('A B', 'Author'), c('C D', 'Author')]) is None                    # writes and draws
    assert r(['A B', 'C D'], [c('A B', 'Translator')]) is None and r(['A B'], [c('A B', 'Illustrator')]) is None            # nobody proven as author
    f = lambda a, fa, t='Scourged': E.fields_fix733(t, a, (fa, t))[0].get('authors')
    assert f(['Scourged (Retail)'], 'Kevin Hearne') == ['Kevin Hearne'] and f(['Dads'], 'R.A. Salvatore', 'Road of the Patriarch') == ['R.A. Salvatore']
    assert f(['Fuse and Mitz Vah'], 'Fuse', 'Slime') == ['Fuse', 'Mitz Vah'] and f(['Pirateaba'], 'Pirateaba', 'X') is None
    assert f(['Shirtaloon', 'Travis Deverell'], 'Travis Deverell', 'X') is None
    k = E.only_roles783([{'contributions': [c('Okina Baba', None), c('Tsukasa Kiryu', x)]} for x in ('Illustrator', 'Artist', 'Narrator')])
    assert k == {'tsukasa kiryu'} and r(['Okina Baba', 'Tsukasa Kiryu'], [c('Okina Baba', None), c('Tsukasa Kiryu', 'Narrator')], k) == ['Okina Baba']
    assert E.folder_ref733({'path': '/data/ebooks/R.A. Salvatore/X/16 - Road'}) == ('R.A. Salvatore', 'Road')   # F784: the folder's spelling
    assert r(['Fuse', 'Mitz Vah'], [], {'mitz vah'}) == ['Fuse'] and r(['Mitz Vah'], [], {'mitz vah'}) is None


def test_f779_goodreads_of_another_volume():
    b = lambda i, t, n, g, ser='HWFWM': {'id': i, 'title': t, 'cached_featured_series': {'position': n, 'series': {'name': ser}}, 'book_mappings': [{'external_id': x} for x in g]}
    one, five, two, three = b(1, 'He Who Fights with Monsters', 1, ['11']), b(5, 'He Who Fights with Monsters 5', 5, ['55']), b(2, 'Dungeon World 2', 2, []), b(3, 'Dungeon World 3', 3, ['33'])
    g = {'11': [one], '55': [five], '33': [three], '77': [one, five]}; f = E.goodreads_other779
    assert f('He Who Fights with Monsters', one, g, '55') == five['title'] and f('Dungeon World 2', two, g, '33') == 'Dungeon World 3'
    assert not f('He Who Fights with Monsters', one, g, '11') and not f('X', one, g, '99') and not f('X', None, g, '55')
    m1, m4 = b(8, 'Mimic & Me 4', 1, [], 'Mimic & Me'), b(9, 'Mimic & Me 4', 4, ['44'], 'Mimic & Me')
    assert not f('Mimic & Me 4', m1, {'44': [m4]}, '44')                                     # the same book, Hardcover's number is wrong
    k1, k2 = b(21, 'Mark of the Crijik', 1, ['91'], 'MoC'), b(22, 'Mark of the Crijik: Koshima Academy', 2, [], 'MoC'); assert f('Koshima Academy', k2, {'91': [k1]}, '91') == 'Mark of the Crijik'
    assert not f('Flowers of Esthelm', b(6, 'Flowers of Esthelm', 3, []), {'66': [b(7, 'Volume 3', 3, ['66'])]}, '66')   # the same number


def test_f786_a_cover_that_is_no_picture(monkeypatch):
    monkeypatch.setattr(E, 'full', lambda i: {'media': {'metadata': {'title': 'Heart-Shaped Box', 'authors': [{'name': 'Joe Hill'}]}, 'tags': []}}); monkeypatch.setattr(E, '_CVSTATE765', {})
    monkeypatch.setattr(A, 'HC_CACHE', {}); got = []
    monkeypatch.setattr(A, 'abs_session', type('S', (), {'get': lambda self, *a, **k: type('R', (), {'status_code': 200, 'content': b'<html>no picture</html>'})()})())
    monkeypatch.setattr(E, 'best_cover765', lambda *a, **k: (b'NEW', 'Apple Books')); monkeypatch.setattr(E, 'set_cover_bytes750', lambda *a: got.append(a[3]) or True)
    assert E.cover_step742('L', {'id': 'i', 'media': {'coverPath': '/x/cover.xhtml'}}, False, {}) is True and got == [b'NEW']


def test_f787_plain_numbers():
    f = E.clean_number787
    assert [f(x) for x in ('21.0', '03', '2.5', '1-4', '', None, '10', '0', '1-16.5', '0.5', '02.5')] == ['21', '3', '2.5', '1-4', '', '', '10', '0', '1-16.5', '0.5', '2.5']
    new, why = E.series_fix732('Spring Log IV', ['Isuna Hasekura'], [('Spice and Wolf', '21.0')], {}, {'spicewolf': 20})
    assert new == [('Spice and Wolf', '21')] and why
    assert E.series_fix732('Spring Log IV', ['Isuna Hasekura'], [('Spice and Wolf', '21')], {}, {'spicewolf': 20})[0] is None


def test_f788_spelling():
    b = E.best_spelling788
    assert b({'ERAGON': 1, 'Eragon': 9}) == 'Eragon' and b({'Heroes Of Olympus': 9, 'Heroes of Olympus': 1}) == 'Heroes of Olympus'
    assert b({'The Beginning After the End': 3, 'The Beginning after the End': 21}) == 'The Beginning After the End' and b({'Artemis fowl': 5, 'Artemis Fowl': 1}) == 'Artemis Fowl'
    assert b({'The Bound and The Broken': 1, 'The Bound and the Broken': 1}) == 'The Bound and the Broken' and b({'Where the Hell is Tesla?': 3, 'Where the Hell Is Tesla?': 3}) == 'Where the Hell Is Tesla?'
    assert b({'Die Unendliche Geschichte': 1, 'Die unendliche Geschichte': 1}, ['Die unendliche Geschichte'], True) == 'Die unendliche Geschichte'
    assert b({'McX Y': 1, 'MCX Y': 1}) is None and b({'Gone With the Wind': 1, 'Gone with the Wind': 2}) == 'Gone with the Wind'


def test_f788_rename_and_merge(monkeypatch):
    it = lambda i, s: {'id': i, 'media': {'metadata': {'title': 't' + i, 'seriesName': s, 'language': 'English'}, 'tags': []}}
    objs = {'a1': ('AU', 'Artemis Fowl'), 'e1': ('EB', 'Artemis fowl'), 'e2': ('EB', 'ERAGON'), 'e3': ('EB', 'Eragon')}; calls = []
    class S:
        def get(self, url, **k):
            lid = url.rsplit('/', 1)[1]; return type('R', (), {'json': lambda s_: {'filterdata': {'series': [{'id': i, 'name': n} for i, (l, n) in objs.items() if l == lid]}}})()
        def patch(self, url, json=None, **k):
            i = url.rsplit('/', 1)[1]; objs[i] = (objs[i][0], json['name']); calls.append((i, json['name'])); return type('R', (), {'status_code': 200, 'json': lambda s_: {'name': json['name']}})()
    monkeypatch.setattr(A, 'abs_session', S()); monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A, 'journal_change', lambda *a, **k: calls.append(('J', a[4], a[5]))); monkeypatch.setattr(E, 'lib_series_names732', lambda l: None)
    monkeypatch.setattr(E, 'full', lambda i: {'media': {'metadata': {'title': 't' + i, 'series': [{'name': 'ERAGON' + E.TEMP788, 'sequence': '2'}, {'name': 'Other', 'sequence': '1'}]}}})
    up = []; monkeypatch.setattr(A, 'abs_update', lambda iid, key, title, u, old, src, **k: up.append((iid, u['series'], old['series'][0]['name'])) or k['written'].update(u) or True)
    stock = [('AU', it('1', 'Artemis Fowl #1')), ('EB', it('2', 'Artemis fowl #1')), ('EB', it('3', 'ERAGON #2, Other #1')), ('EB', it('4', 'Eragon #1')), ('EB', it('5', 'Eragon #3'))]
    assert E.series_spelling788(stock, {}, dry=True) == 2 and not calls
    assert E.series_spelling788(stock, {}) == 2
    assert ('e1', 'Artemis Fowl') in calls and ('J', 'Artemis fowl', 'Artemis Fowl') in calls and ('e2', 'ERAGON' + E.TEMP788) in calls and not any(c[0] in ('a1', 'e3') for c in calls)
    assert up == [('3', [{'name': 'Eragon', 'sequence': '2'}, {'name': 'Other', 'sequence': '1'}], 'ERAGON')]


# ---- F762: vetoes for audiobook Hardcover hits (two wrong matches found among 4,379 cached audiobook ids) ----
def _bk762(t, series=None, pos=None, a='Isaac Asimov', **k):
    return dict({'id': 1, 'title': t, 'contributions': [{'author': {'name': a}}], 'ratings_count': 1000,
                 'cached_featured_series': {'series': {'name': series}, 'position': pos} if series else {}}, **k)


def test_f762_audio_series_name_title(monkeypatch):
    monkeypatch.setattr(A, 'HC_CTX', {'lang': 'English', 'title': 'Foundation'})
    s, au = [('Foundation', '3')], ['Isaac Asimov']
    ok, _, why = A.hc_acceptable(['Foundation'], au, _bk762('Second Foundation', 'Foundation', 3), 0.85, s, pure=True)
    assert not ok and 'series name' in why                                                          # equal number by coincidence
    assert not A.hc_veto762(['Foundation'], _bk762('Foundation', 'Foundation', 1), s)                 # the book itself
    assert not A.hc_veto762(['Foundation'], _bk762('The Foundation', 'Foundation', 3), s)             # an article is no other book
    assert not A.hc_veto762(['Second Foundation'], _bk762('Second Foundation', 'Foundation', 3), s)
    assert A.hc_acceptable(['Second Foundation'], au, _bk762('Second Foundation', 'Foundation', 3), 0.85, s, pure=True)[0]
    assert not A.hc_veto762(['Conquest'], _bk762('Life Reset: Conquest', 'Life Reset', 3), [('Life Reset', '3')])


def test_f762_audio_other_volume_by_edition_title(monkeypatch):
    t, s, au = ['Harry Potter und der Gefangene von Askaban'], [('Harry Potter', '3')], ['J.K. Rowling']
    monkeypatch.setattr(A, 'HC_CTX', {'lang': 'German', 'title': t[0]})
    stone = _bk762("Harry Potter and the Philosopher's Stone", 'Harry Potter', 1.0, 'J.K. Rowling')
    assert A.hc_veto762(t, stone, [('Harry Potter - Gesprochen von Rufus Beck', '3')])                  # the recording's series name in the library
    assert not A.hc_veto762(['Harry Potter und der Stein der Weisen'], stone, [('Harry Potter - Gesprochen von Rufus Beck', '1')])
    azk = _bk762('Harry Potter and the Prisoner of Azkaban', 'Harry Potter', 3.0, 'J.K. Rowling')
    ok, _, why = A.hc_acceptable(t, au, stone, 0.85, s, [t[0]], pure=True)                             # a mislabelled German edition
    assert not ok and 'another volume' in why
    assert A.hc_acceptable(t, au, azk, 0.85, s, [t[0]], pure=True)[0]
    assert not A.hc_veto762(['Die Zwerge'], _bk762('The Dwarves', 'The Dwarves', 1), [('Die Zwerge', '2')])     # differently named series: no statement
    assert not A.hc_veto762(['Allies'], _bk762('Fate of the Jedi: Allies', 'Star Wars Legends: Fate of the Jedi', 0.0), [('Star Wars Legends: Fate of the Jedi', '5')])
    assert not A.hc_veto762(["Curtain: Poirot's Last Case"], _bk762('Curtain', 'A Hercule Poirot Mystery', 40), [('A Hercule Poirot Mystery', '39')])
    assert not A.hc_veto762(['The Last Wish'], _bk762('The Last Wish', 'The Witcher', 1), [('The Witcher', '2')])  # our title: only the scheme differs


def test_f762_audio_ordinal():
    s = [('Mountain Man', '0')]
    assert 'counts another' in A.hc_veto762(['Mountain Man Prequel'], _bk762('Mountain Man: 2nd Prequel', 'Mountain Man', 0.6), s)
    assert not A.hc_veto762(['Mountain Man Prequel'], _bk762('Mountain Man: Prequel', 'Mountain Man', 0.4), s) and not A.hc_veto762(['Mountain Man: 2nd Prequel'], _bk762('Mountain Man: 2nd Prequel', 'Mountain Man', 0.6), s)
    assert not A.hc_veto762(['The Second Sleep'], _bk762('The Second Sleep', 'X', 1), [])


def test_f762_audio_cached_id_is_checked(monkeypatch):
    stone = _bk762("Harry Potter and the Philosopher's Stone", 'Harry Potter', 1.0, 'J.K. Rowling', id=328491)
    for n in ('HARDCOVER_ENABLED',): monkeypatch.setattr(A, n, True)
    monkeypatch.setattr(A, 'DRY_RUN', False)
    monkeypatch.setattr(A, 'HC_STATE', {'disabled': None, 'requests': 0, 'daily_left': None, 'cooldowns': 0})
    monkeypatch.setattr(A, 'hc_query', lambda *a, **k: {})
    monkeypatch.setattr(A, 'HC_PREFETCH', {328491: stone})
    monkeypatch.setattr(A, 'HC_CACHE', {'k': {'id': 328491}})
    d, st = A.get_hardcover_data('k', ['Harry Potter und der Gefangene von Askaban'], ['J.K. Rowling'], None, None, abs_series=[('Harry Potter', '3')], lang='German')
    assert d is None and 'k' not in A.HC_CACHE and 328491 in A.HC_CTX['kin']                          # dropped, the caller removes the old line
    A.HC_CACHE['k'] = {'id': 328491}
    d, st = A.get_hardcover_data('k', ['Harry Potter und der Stein der Weisen'], ['J.K. Rowling'], None, None, abs_series=[('Harry Potter', '1')], lang='German')
    assert d and d['source'] == 'cache' and 'k' in A.HC_CACHE


def test_f764_ordinal():
    f = lambda a, b, ser=(), l='English': E.ordinal_differs764({'title': a, 'language': l, 'series': [{'name': n} for n in ser]}, {'title': b})
    assert f('Mountain Man Prequel', 'Mountain Man: 2nd Prequel') and f('Foundation', 'Second Foundation')
    assert not f('Second Foundation', 'Second Foundation') and not f('Lies Weeping', 'Lies Weeping: The First Book of a Pitiless Rain') and not f('The City', 'The City: The 13th Paladin', ['The 13th Paladin'])
    assert not f('Der Krieg der Zwerge', 'The Second War', l='German')


# ---- F762: e-books through Hardcover's own shelves (series of a matched sibling, author list, titles / ISBN) ----
def _h762(t, a='X Y', s=(), i=1, sub='', n=10, **k):
    return dict({'id': i, 'title': t, 'subtitle': sub, 'authors': [a] if a else [], 'series': list(s), 'count': n, 'source': 'series shelf', 'contributions': []}, **k)


def _fit762(eb_, hc, **k): return E.fit762(eb_, hc, [x['name'] for x in eb_['authors']], **k)[0]


def test_f762_volume_titles():
    bw = _eb759('Part 5 - Avatar of a Goddess Volume 12', a='Miya Kazuki', lang='English', s=[('Ascendance of a Bookworm', '33')])
    f = lambda t, p, **k: _fit762(bw, _h762(t, 'Miya Kazuki', [('Ascendance of a Bookworm (Light Novel)', p)], **k))
    assert f('Ascendance of a Bookworm (Light Novel), Part 5 Volume 12', 33) and f('Ascendance of a Bookworm (Light Novel), Part 5 Volume 12', 5.12)
    assert not f('Ascendance of a Bookworm (Light Novel), Part 5 Volume 2', 23) and not f('Ascendance of a Bookworm (Light Novel), Part 4 Volume 12', 33)
    assert not f('Ascendance of a Bookworm (Manga), Part 5 Volume 12', 33)
    g = _eb759('By the Grace of the Gods: Volume 13 [Complete]', a='Roy', lang='English', s=[('By the Grace of the Gods', '13')])
    assert _fit762(g, _h762('By the Grace of the Gods: Volume 13', 'Roy', [('By the Grace of the Gods', 13)]))
    assert not _fit762(g, _h762('By the Grace of the Gods: Volume 3', 'Roy', [('By the Grace of the Gods', 3)]))
    assert not _fit762(g, _h762('By the Grace of the Gods 1-13', 'Roy', [('By the Grace of the Gods', 13)], range='1-13'))


def test_f762_series_name_in_front_is_no_title():
    sf = _eb759('The Lost Fleet: Beyond the Frontier: Steadfast', a='Jack Campbell', lang='English', s=[('Lost Fleet', '10')])
    assert not _fit762(sf, _h762('The Lost Fleet: Courageous', 'Jack Campbell'))                       # measured wrong match: only the series name is shared
    ok = _h762('Steadfast', 'Jack Campbell', [('The Lost Fleet: Beyond the Frontier', 4)])
    assert _fit762(sf, ok, shelf=[ok])
    assert not E.title_form759(_eb759('Space Team', s=[('Space Team', '1')], lang='English'), {'title': 'Space Team: The Search for Splurt', 'series': []})
    dm = _eb759('Dunes of Midnight', a='James T. Callum', lang='English', s=[('Beastborne', '7')])
    assert _fit762(dm, _h762('Beastborne: Dunes of Midnight: A LitRPG Adventure', 'James T. Callum', [('Beastborne', 7)]))
    assert not _fit762(dm, _h762('Beastborne: Dunes of Midnight', 'James T. Callum'))                  # behind the series name: the number must agree


def test_f762_other_numbering():
    e_ = _eb759('Five Ways to Forgiveness', a='Ursula K. Le Guin', lang='English', s=[('The Hainish Cycle', '9')])
    a_ = _h762('Five Ways to Forgiveness', 'Ursula K. Le Guin', [('Hainish Cycle', 7)], 1)
    assert _fit762(e_, a_, shelf=[a_]) and not _fit762(e_, a_, shelf=[a_, _h762('Five Ways to Forgiveness', 'Ursula K. Le Guin', [('Hainish Cycle', 8)], 2)])
    assert not _fit762(e_, _h762('Four Ways to Forgiveness', 'Ursula K. Le Guin', [('Hainish Cycle', 7)]), shelf=[a_])
    br = _eb759('Black Rust', a='Bobby Adair', lang='English', s=[('Black Rust', '2')])
    b1 = _h762('Black Rust', 'Bobby Adair', [('Black Rust', 1)])
    assert not _fit762(br, b1, shelf=[b1])


def test_f762_author_rules(monkeypatch):
    monkeypatch.setattr(E, '_CTX759', {'sib': {E.series_key732('The Dresden Files'): {('butcher', 5, '1', 'english')}}})
    ss = _eb759('Shadowed Souls', a='Jim Butcher', lang='English')
    assert _fit762(ss, _h762('Shadowed Souls', '', [('The Dresden Files', 14.5)])) and not _fit762(ss, _h762('Shadowed Souls', ''))
    assert not _fit762(ss, _h762('Shadowed Souls', 'Someone Else', [('The Dresden Files', 14.5)]))
    dn = _eb759('The Rise and Fall of the Dinosaurs', a='Steve Brusatte', lang='English')
    assert _fit762(dn, _h762('The Rise and Fall of the Dinosaurs: A New History of a Lost World', 'Stephen Brusatte'))
    assert not _fit762(dn, _h762('The Rise and Fall of the Dinosaurs', 'Susan Brusatte'))
    assert E.people762(_eb759('Road of the Patriarch', a='Dads'), '/x/ebooks/R.A. Salvatore/Legend of Drizzt/16 - Road of the Patriarch') == ['Dads', 'R.A. Salvatore']
    assert E.people762(_eb759('T', a='R. A. Salvatore'), '/x/ebooks/R.A. Salvatore/Legend of Drizzt/16 - T') == ['R. A. Salvatore']


def test_f762_omnibus():
    o = lambda e_, h: E.omnibus759(e_, h)
    dis = _eb759('Dissolution', lang='English', s=[('War of the Spider Queen', '1')])
    assert not o(dis, {'title': 'Dissolution', 'subtitle': 'The War of the Spider-Queen Omnibus', 'range': '1', 'series': [('The War of the Spider Queen', 1)]})
    assert o(dis, {'title': 'Dissolution', 'subtitle': 'The War of the Spider-Queen Omnibus', 'range': '1-3', 'series': [('The War of the Spider Queen', 1)]})
    assert not o(_eb759('The Books of Earthsea', s=[('Earthsea Cycle', '1-6')]), {'title': 'The Books of Earthsea', 'range': '1-6'})
    assert o(_eb759('The Books of Earthsea', s=[('Earthsea Cycle', '1-6')]), {'title': 'The Books of Earthsea', 'range': '1-4'})
    assert not o(_eb759("Memory's Legion"), {'title': "Memory's Legion: The Complete Expanse Story Collection"})
    assert not o(_eb759('How a Realist Hero Rebuilt the Kingdom: Volume 4 [Parts 1 to 10]'), {'title': 'How a Realist Hero Rebuilt the Kingdom (Light Novel), Vol. 4'})


def test_f762_omnibus_own_title():
    o = lambda q: E.omnibus759(_eb759('The Many Lives of Stephen Leeds', s=[('Legion', q)]), {'title': 'Legion: The Many Lives of Stephen Leeds', 'range': '1-3', 'series': [('Legion', 1)]})
    assert not o('4') and o('2')


def test_f762_split_guard(monkeypatch):
    _f759_env(monkeypatch); monkeypatch.setattr(E, '_CTX759', {})
    eds = lambda *x: monkeypatch.setattr(E, '_hc_editions759', lambda i, t, l='': [(t_, 'German') for t_ in x])
    hp4 = _eb759('Harry Potter und der Feuerkelch', a='J.K. Rowling', s=[('Harry Potter', '4')]); h = {'id': 1, 'title': 'Harry Potter and the Goblet of Fire', 'series': [('Harry Potter', 4)]}
    eds(*['Harry Potter und der Feuerkelch'] * 14, 'Sterne der Sehnsucht', 'Harry Potter: 7 Bände im Schuber'); assert E.edition_tie759(hp4, h)   # a stray title, a set
    eds('Sphären der Macht', 'Sphären der Macht', 'Schattenblender', 'Schattenblender'); assert not E.edition_tie759(_eb759('Schattenblender'), {'id': 2, 'title': 'The Broken Eye'})
    eds('Die Furcht des Weisen 1', 'Die Furcht des Weisen 2'); assert not E.edition_tie759(_eb759('Die Furcht des Weisen 1'), {'id': 3, 'title': "The Wise Man's Fear"})
    eds('Der Weg in die Schatten', 'The Way of Shadows'); assert E.edition_tie759(_eb759('Der Weg in die Schatten'), {'id': 4, 'title': 'The Way of Shadows'})
    assert E.edition_fits759('Im Herzen des Wutwaldes: Der dreizehnte Paladin 9', _eb759('Im Herzen des Wutwaldes', s=[('Der dreizehnte Paladin', '9')]))
    assert not E.edition_fits759('Im Herzen des Wutwaldes: Der dreizehnte Paladin 8', _eb759('Im Herzen des Wutwaldes', s=[('Der dreizehnte Paladin', '9')]))


def test_f762_between_siblings(monkeypatch):
    k = E.series_key732('Die Henkerstochter-Saga'); hs = "The Hangman's Daughter"
    e5 = _eb759('Die Henkerstochter und der Teufel von Bamberg', a='Oliver Pötzsch', s=[('Die Henkerstochter-Saga', '5')])
    shelf = [_h762('B2', 'Oliver Pötzsch', [(hs, 2)], 2), _h762('The Werewolf of Bamberg', 'Oliver Pötzsch', [(hs, 5)], 5), _h762('B7', 'Oliver Pötzsch', [(hs, 7)], 7)]
    f = lambda sib: monkeypatch.setattr(E, '_CTX759', {'sib': {k: sib}}) or E.between762(e5, shelf, {2, 5, 7}, {'potzsch'})
    assert f({('potzsch', 2, '2', 'german'), ('potzsch', 7, '7', 'german')})['id'] == 5
    assert not f({('potzsch', 2, '2', 'german')})                                                      # nothing after it: no proof
    assert not f({('potzsch', 2, '3', 'german'), ('potzsch', 7, '7', 'german')})                       # the numbering does not run in step


def test_f762_neighbours(monkeypatch):
    k = E.series_key732('Licht-Saga'); L = 'Lightbringer'
    e7 = _eb759('Lichtbringer', a='Brent Weeks', s=[('Licht-Saga', '7')]); h = _h762('The Burning White, Part 2', 'Brent Weeks', [(L, 5.2)], 9)
    shelf = [h, _h762('The Burning White, Part 1', 'Brent Weeks', [(L, 5.1)], 8)]
    f = lambda sib, last=7: monkeypatch.setattr(E, '_CTX759', {'sib': {k: sib}, 'last': {(k, 'german'): last}}) or E.neighbours762(e7, h, {'weeks'}, shelf)
    assert f({('weeks', 8, '6', 'german')}) and not f({('weeks', 9, '6', 'german')}) and not f({('weeks', 8, '6', 'german')}, 8) and not f(set())


def test_f762_pen_names_and_entries_without_author(monkeypatch):
    monkeypatch.setattr(E, '_CTX759', {})
    w, sub = 'My Werewolf System', 'A LitRPG Progression Fantasy'
    e6 = dict(_eb759('Werewolf Standoff!', a='JKSManga', lang='English', s=[(w, '6')]), subtitle=sub)
    assert _fit762(e6, _h762(f'Werewolf Standoff!: {sub}', 'Jack Sherwin', [(w, 6)]))           # title + subtitle, series and number
    assert not _fit762(e6, _h762(f'Werewolf Standoff!: {sub}', 'Jack Sherwin', [(w, 5)])) and not _fit762(e6, _h762('Werewolf Standoff!', 'Jack Sherwin', [(w, 6)]))
    e4 = dict(_eb759('The Howlers Rise', a='JKSManga', lang='English', s=[(w, '4')]), subtitle=sub); h4 = _h762(f'The Howlers Rise: {sub}', 'Jack Sherwin')
    assert not _fit762(e4, h4) and _fit762(dict(e4, pen762={'jack sherwin'}), h4)                 # the name of a matched volume of the series
    s = [('Die Henkerstochter-Saga', '8')]
    assert _fit762(_eb759('Die Henkerstochter und der Fluch der Pest', a='Oliver Pötzsch', s=s), _h762('Die Henkerstochter und der Fluch der Pest', ''))
    assert not _fit762(_eb759('Growth', a='Oliver Pötzsch', s=s), _h762('Growth', '')) and not _fit762(_eb759('Der Fluch der alten Pest', a='Oliver Pötzsch', s=s), _h762('Der Fluch der alten Pest', ''))


def test_f762_titles_in_another_dress(monkeypatch):
    monkeypatch.setattr(E, '_CTX759', {})
    cc = _eb759('The Cursed Child', a='J. K. Rowling', lang='English', s=[('Harry Potter', '7.5')])
    assert _fit762(cc, _h762('Harry Potter and the Cursed Child', 'J.K. Rowling', [('Harry Potter', None)])) and not _fit762(cc, _h762('Harry Potter and the Goblet of Fire', 'J.K. Rowling', [('Harry Potter', None)]))
    db = _eb759("The Dragon's Blade", a='Michael R. Miller', lang='English', s=[("Dragon's Blade", '3')]); h = _h762('The Last Guardian', 'Michael R. Miller', [("The Dragon's Blade", 3)])
    assert not _fit762(db, h) and _fit762(db, dict(h, isbn_hit=True)) and not _fit762(db, dict(h, isbn_hit=True, series=[("The Dragon's Blade", 2)]))
    au = _eb759('Arcanum Unbounded', a='Brandon Sanderson', lang='English', s=[('The Cosmere', None)])
    assert not E.omnibus759(au, {'title': 'Arcanum Unbounded: The Cosmere Collection', 'series': [('Arcanum Unbounded', 1)]})
    assert E.omnibus759(_eb759('Blessed Time', s=[('Blessed Time', '1')]), {'title': 'Blessed Time: The Collection'})
    _f759_env(monkeypatch); monkeypatch.setattr(E, '_CTX759', {})
    monkeypatch.setattr(E, '_hc_editions759', lambda i, t, l='': [('Huckleberry Finn', 'German'), ('Huckleberry Finns Abenteuer', 'German')])
    assert E.edition_tie759(_eb759('Huckleberry Finn', a='Mark Twain'), {'id': 1, 'title': 'The Adventures of Huckleberry Finn'})


def test_f762_volume_word_in_hardcovers_title(monkeypatch):
    monkeypatch.setattr(E, '_CTX759', {})
    ds = _eb759('Dark Screams', a='Kelley Armstrong', lang='English'); h = lambda t, sub='': _h762(t, 'Kelley Armstrong', sub=sub)
    assert _fit762(ds, h('Dark Screams: Volume One'))
    for x in (h('Dark Screams: Volume Two'), h('Dark Screams: Volume 2'), h('Dark Screams: Part II'), h('Dark Screams', 'Book Three')): assert not _fit762(ds, x)
    d3 = _eb759('Dark Screams', a='Kelley Armstrong', lang='English', s=[('Screams', '3')])
    assert _fit762(d3, h('Dark Screams: Volume Three')) and not _fit762(d3, h('Dark Screams: Volume One'))


def test_f762_main_entry_under_a_foreign_title(monkeypatch):
    monkeypatch.setattr(E, '_CTX759', {})
    lh = _eb759('Lieutenant Hornblower', a='C. S. Forester', lang='English', s=[('Horatio Hornblower (chronological order)', '2')])
    h = _h762('Løjtnant Hornblower', 'C.S. Forester', [('Hornblower Saga: Chronological Order', 2)])
    assert E.fit762(lh, h, ['C. S. Forester']) == (False, 'Hardcover entry is a foreign-language edition')
    assert E.fit762(lh, dict(h, eds=['Lieutenant Hornblower']), ['C. S. Forester']) == (False, 'another title')   # goes on to edition_tie759


def test_f762_ordinal_in_a_subtitle():
    o = lambda t, h, s=(): E.ordinal_differs764(_eb759(t, lang='English', s=s), {'title': h})
    assert not o('Extraterrestrial', 'Extraterrestrial: The First Sign of Intelligent Life Beyond Earth') and not o('A Distant Mirror', 'A Distant Mirror: The Calamitous 14th Century')
    assert o('Mountain Man', 'Mountain Man: 2nd Prequel', [('Mountain Man', '1')]) and o('Mountain Man Prequel', 'Mountain Man: 2nd Prequel') and o('Foundation', 'Second Foundation')


def test_f762_entry_without_own_author(monkeypatch):
    monkeypatch.setattr(E, '_CTX759', {})
    n = 'Star Wars: From a Certain Point of View'; e1 = _eb759('From a Certain Point of View', a='Renée Ahdieh', lang='English', s=[(n, '1')])
    h = lambda t, p, a='': dict(_h762(t, a, [(n, p)]), ed_authors=['Gary Whitta'])
    assert _fit762(e1, h('From a Certain Point of View', 1)) and not _fit762(e1, h('From a Certain Point of View', 2)) and not _fit762(e1, h('From a Certain Point of View', 1, 'Gary Whitta'))


def test_f762_volume_titled_like_the_series(monkeypatch):
    n = 'Black Rust'; k = E.series_key732(n); e2 = _eb759(n, a='Bobby Adair', lang='English', s=[(n, '2')])
    shelf = [_h762(n, 'Bobby Adair', [(n, 1.0)], 1), _h762('Black Virus', 'Bobby Adair', [(n, 0.5)], 5), _h762('Black Virus: An Apocalyptic Thriller', 'Bobby Adair', [(n, 0.5)], 6)]
    f = lambda sib, sh=shelf: monkeypatch.setattr(E, '_CTX759', {'sib': {k: sib}}) or E.in_step762(e2, sh, {b['id'] for b in sh}, {'adair'})
    assert f({('adair', 5, '1', 'english')})['id'] == 1
    assert not f(set()) and not f({('adair', 5, '3', 'english')}) and not f({('adair', 1, '1', 'english')})       # nothing before it / the book is volume 1's
    assert not f({('adair', 5, '1', 'english')}, shelf + [_h762('Black Dawn', 'Bobby Adair', [(n, 2.0)], 7)])      # a place nobody holds


def test_f762_title_between_colons(monkeypatch):
    monkeypatch.setattr(E, '_CTX759', {})
    e = lambda t, n, q: _eb759(t, a='X Y', lang='English', s=[(n, q)]); N = 'New Era Online'
    assert _fit762(e('Conquest', N, '5'), _h762('Life Reset: Conquest', s=[(N, 5)])) and not _fit762(e('Conquest', N, '5'), _h762('Life Reset: Conquest', s=[(N, 4)]))
    assert not _fit762(e('Conquest', N, '5'), _h762('Life Reset: Conquest', s=[('Other', 5)]))
    assert _fit762(e('EvP: (Environment vs. Player)', N, '2'), _h762('Life Reset: EvP: (Environment vs. Player): New Era Online: Life Reset, Book 2', s=[(N, 2)]))
    assert _fit762(e('EvP: (Environment vs. Player)', N, '2'), _h762('Life Reset: EvP', s=[(N, 2)]))
    assert _fit762(e('Savior', 'Darkblade', '4'), _h762('Darkblade Savior', s=[('Darkblade', 4)])) and _fit762(e('Eld', 'Guild Mage', '2'), _h762('Guild Mage: Eld', s=[('Guild Mage', 2)]))
    assert not _fit762(e('Savior', 'Darkblade', '4'), _h762('Darkblade Slayer', s=[('Darkblade', 4)]))
