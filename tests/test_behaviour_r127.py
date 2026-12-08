"""Field loop 'description' (2026-12-08): the offline audit tools/field_audit_description.py - its groups on synthetic rows (text, language,
another book's text, rating block, HTML junk), the helper simulation (build_description, Audible's own summary, block_lost, a text the
last run kept), locks (lock_description vs lock_metadata), the 'Werbezeilen ok' rule and the run on a tiny slim DB (the nightly adapter's
path, books.description in the slim copy)."""
import json, os, sqlite3, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'tools'))
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
import field_audit_description as F

A = F.A
L = 'L'
AUD = {'count': 120, 'overall': 4.5, 'performance': 4.6, 'story': 4.4}
HC = {'count': 50, 'val': 4.04}
PLOT = ("When the ancient gate opens beneath the city, the young smith Mara has to leave her forge and follow the river to the north, "
        "where the old kings sleep and the dragons wait for the one who can wake them. She has a hammer, a map and a stubborn friend.")
PLOT2 = ("Far in the south the desert empire of Kesh sends its last fleet across the burning sea, and the exiled prince Tavin has only "
         "nine days to find the lost crown before his brother takes the throne and the sand swallows the old capital for ever.")
PLOT3 = ("In a quiet village by the sea an old lighthouse keeper finds a letter that was never sent, and with it the story of a "
         "summer fifty years ago, of a shipwreck nobody talks about and of the girl who swam out into the storm to save a stranger.")
PLOT_DE = ("Als sich das alte Tor unter der Stadt öffnet, muss die junge Schmiedin Mara ihre Werkstatt verlassen und dem Fluss nach Norden "
           "folgen, wo die alten Könige schlafen und die Drachen auf die eine warten, die sie wecken kann. Sie hat einen Hammer und eine Karte.")


PLOT_DE2 = ("Im Winter des großen Krieges flieht der junge Bauer Jonas mit seiner Schwester in die Berge, denn die Soldaten des Königs "
            "suchen nach dem Jungen, der das Feuer sprechen hört. Auf dem Weg begegnen sie einer alten Frau, die mehr über ihn weiß als er selbst.")
PLOT_DE3 = ("Ein Kommissar aus Hamburg wird auf eine kleine Insel in der Nordsee gerufen, weil dort ein Fischer verschwunden ist. Die Leute "
            "schweigen, das Wetter wird schlechter, und bald merkt er, dass auf der Insel nicht nur ein Geheimnis versteckt ist, sondern viele.")
WORDS = ('alpha', 'bravo', 'charlie', 'delta', 'echo', 'foxtrot', 'golf', 'hotel', 'india', 'juliet', 'kilo', 'lima')


def uniq(i):
    """PLOT made unique within the first 400 normalized characters (no 'same text on two books' flag between synthetic rows)."""
    return f"{WORDS[i]} {WORDS[i]} {WORDS[i]}. " + PLOT


def desc(text, aud=AUD, hc=HC):
    """A description like the script writes it: the rating block on top + the text."""
    return A.build_description(text, {'Audible': aud, 'Hardcover': hc}, {})


def b(i, title, text=PLOT, **kw):
    kw.setdefault('asin', f'A{i}')
    return F.make_book(f'{L}_{i}', title, text if text is None or '───' in text else desc(text), **kw)


def flags(bk): return {f['flag'] for f in bk['flags']}


def fl(bk, name): return next(f for f in bk['flags'] if f['flag'] == name)


def idx(**kw):
    """summary_index.json: asin -> [title, normalized start of Audible's summary]."""
    return {a: [t, A._sum_norm(s)[:800]] for a, (t, s) in kw.items()}


def test_text_groups():
    empty = b(1, 'Empty', '')
    near = b(2, 'Near', 'Kirill Klevanski presents book seven in the Dragon Heart series...')
    short = b(3, 'Short', 'A short own text that is longer than eighty characters but still far below the two hundred of a blurb.')
    link = b(4, 'Link', 'Book 1 of [Fellowship of the Ring](https://openlibrary.org/works/OL1W)')
    credit = b(5, 'Credit', 'Narrated by MacLeod Andrews.')
    series_list = b(6, 'List', 'Book 1: The Gate<br>Book 2: The River<br>Book 3: The Kings<br>Book 4: The Dragons')
    bio = b(7, 'Bio', 'Ann Author is a writer who lives in Oregon with her two dogs and a cat. She has written twelve novels.', authors=['Ann Author'])
    fine = b(8, 'Fine', PLOT)
    ad = b(9, 'Ad', 'A NEW YORK TIMES BESTSELLER! Now a major motion picture! ' + PLOT)   # 'Werbezeilen ok'
    side = {'summary_index': idx(A1=('Empty', PLOT2))}
    F.audit([empty, near, short, link, credit, series_list, bio, fine, ad], side)
    assert fl(empty, 'text:empty')['helper'] == 'book_step:audible_wins'
    assert fl(near, 'text:near_empty')['helper'] is None and F.error_flags(near)
    assert flags(short) == {'text:short'} and not F.error_flags(short)
    assert 'text:junk_only' in flags(link)
    assert 'text:narrator_credit' in flags(credit) and 'text:short' not in flags(credit)
    assert 'text:series_list' in flags(series_list)
    assert 'text:author_bio' in flags(bio)
    assert not fine['flags'] and not ad['flags']


def test_language_and_locks():
    en_on_de = b(1, 'Der Hobbit', PLOT, language='German')
    de_on_de = b(2, 'Die Schmiedin', PLOT_DE2, language='German')
    de_on_en = b(3, 'The Smith', PLOT_DE3, language='English')
    locked = b(4, 'Locked', PLOT, language='German', tags={'lock_description'})
    meta_lock = b(5, 'Meta', PLOT, language='German', tags={'lock_metadata'})
    side = {'summary_index': idx(A1=('Der Hobbit', PLOT_DE))}
    F.audit([en_on_de, de_on_de, de_on_en, locked, meta_lock], side)
    assert fl(en_on_de, 'lang:other_language')['helper'] == 'book_step:language_wrong'
    assert not de_on_de['flags']
    assert fl(de_on_en, 'lang:other_language')['helper'] is None
    assert not locked['flags'] and not meta_lock['flags']       # lock_metadata keeps the TEXT (F93)


def test_other_books_text():
    wrong = b(1, 'Tom Sawyer', PLOT2, asin='T1')                  # Iron Gold's summary on Tom Sawyer
    iron = b(2, 'Iron Gold', PLOT2, asin='T2')
    copy_a = b(3, 'Dragon Heart 1', PLOT, asin='D1')
    copy_b = b(4, 'Dragon Heart 4', PLOT, asin='D4')
    blurb_a = b(5, 'Shield Hero 1', PLOT_DE.replace('Mara', 'Naofumi'), asin='S1', language='German')
    blurb_b = b(6, 'Shield Hero 3', PLOT_DE.replace('Mara', 'Naofumi'), asin='S3', language='German')
    edition_a = b(7, 'Same Book', PLOT3, asin='E1')              # two recordings of one book share the publisher text
    edition_b = b(8, 'Same Book', PLOT3, asin='E2')
    side = {'summary_index': idx(T1=('Tom Sawyer', 'Tom Sawyer lives with his aunt Polly on the Mississippi river ' * 4), T2=('Iron Gold', PLOT2),
                                 D1=('Dragon Heart 1', PLOT), D4=('Dragon Heart 4', PLOT2 + ' four'),
                                 S1=('Shield Hero 1', PLOT_DE.replace('Mara', 'Naofumi')), S3=('Shield Hero 3', PLOT_DE.replace('Mara', 'Naofumi')))}
    F.audit([wrong, iron, copy_a, copy_b, blurb_a, blurb_b, edition_a, edition_b], side)
    assert fl(wrong, 'other:summary_of_other_book')['helper'] == 'book_step:other_book_summary' and "'Iron Gold'" in fl(wrong, 'other:summary_of_other_book')['note']
    assert fl(wrong, 'other:copied_text')['helper'] == 'book_step:shared_desc'
    assert flags(iron) == {'other:shared_audible_blurb'} and not F.error_flags(iron)   # its own Audible summary
    assert 'other:shared_audible_blurb' in flags(copy_a) and fl(copy_b, 'other:copied_text')
    assert flags(blurb_a) == {'other:shared_audible_blurb'} and flags(blurb_b) == {'other:shared_audible_blurb'}   # user rule 2026-11-16
    assert not edition_a['flags'] and not edition_b['flags']


def test_own_text_after_cut_lead():
    raw = 'A foreword by Ann Author is included on PDF. ' * 3 + PLOT + ' ' + PLOT2
    bk = b(1, 'Gwendy', PLOT + ' ' + PLOT2, asin='G1')
    F.audit([bk], {'summary_index': idx(G1=('Gwendy', raw))})
    assert bk['own'] and not bk['flags']                         # Audible's text minus the shop note the step cut (F407)


def test_block_groups():
    jr_block = b(1, 'Lost', None)
    jr_block['desc'] = uniq(1)                                      # ABS rescan reloaded the text without our block
    double = b(2, 'Double', None)
    double['desc'] = desc(uniq(2)) + '<br><br>' + desc('')
    bottom = b(3, 'Bottom', None)
    bottom['desc'] = uniq(3) + '<br><br>' + desc('')
    stale = b(4, 'Stale', uniq(4))
    rounding = b(5, 'Rounding', uniq(5))
    journal_old = b(6, 'Journal', uniq(6))
    removed = b(7, 'Removed', uniq(7))
    changed = b(8, 'Changed', uniq(8))
    old_frame = b(9, 'Old frame', None)
    old_frame['desc'] = '⭐ Ratings & Infos ⭐<br>Audible (5):<br>🏆 4.0 / 5 - Overall<br>⭐<br>' + uniq(9)
    side = {'journal': {jr_block['key']: ('2026-12-01T00:00:00', 'ratings', desc(uniq(1))),
                        journal_old['key']: ('2026-12-01T00:00:00', 'ratings', desc(uniq(6), hc={'count': 77, 'val': 4.4})),
                        changed['key']: ('2026-12-01T00:00:00', 'ratings', desc(PLOT2))},
            'last_run': {stale['key']: {'parts': {'Audible', 'Hardcover'}, 'hc': (51, 4.04), 'aud': None, 'dry': False, 'ts': '2026-12-02T00:00:00'},
                         rounding['key']: {'parts': {'Audible', 'Hardcover'}, 'hc': (50, 4.05), 'aud': None, 'dry': False, 'ts': '2026-12-02T00:00:00'},
                         double['key']: {'parts': {'Audible'}, 'hc': None, 'aud': None, 'dry': True, 'ts': ''}},
            'removed': {removed['key']: {'Hardcover'}}}
    F.audit([jr_block, double, bottom, stale, rounding, journal_old, removed, changed, old_frame], side)
    assert fl(jr_block, 'block:missing')['helper'] == 'scan:block_lost'
    assert 'block:double' in flags(double)
    assert fl(bottom, 'block:wrong_position')['helper'] == 'book_step:build_description'
    assert '51' in fl(stale, 'block:stale_vs_last_run')['note']
    assert not rounding['flags']                                 # the log's 4.05 is 4.04 rounded: block 4.0 is right
    assert 'Hardcover 50/4.0 vs written 77/4.4' in fl(journal_old, 'block:stale_vs_journal')['note']
    assert flags(removed) == {'block:source_removed_back'}
    assert flags(changed) == {'text:changed_since_write'} and not F.error_flags(changed)
    assert 'block:old_frame' in flags(old_frame)
    F.audit([bottom], {'settings': {'position': 'bottom', 'order': list(F.SOURCES)}})
    assert not bottom['flags']
    for t in ('lock_description', 'lock_all'):
        lk = b(20, 'Locked', None, tags={t}); lk['desc'] = PLOT
        F.audit([lk], {'journal': {lk['key']: ('2026-12-01T00:00:00', 'ratings', desc(PLOT))}})
        assert not lk['flags']
    meta = b(21, 'Meta', None, tags={'lock_metadata'}); meta['desc'] = PLOT
    F.audit([meta], {'journal': {meta['key']: ('2026-12-01T00:00:00', 'ratings', desc(PLOT))}})
    assert flags(meta) == {'block:missing'}                      # lock_metadata: the block is still renewed (F93)


def test_html_groups_and_build_description():
    lit = b(1, 'Literal', PLOT)
    lit['desc'] = lit['desc'] + '\\nThe end.'
    amp = b(2, 'Amp', PLOT + ' Swords &amp;amp; Sorcery.')
    amp['desc'] = desc(PLOT) + ' Swords &amp;amp; Sorcery.'
    tags = b(3, 'Tags', None); tags['desc'] = desc(PLOT) + '&lt;p&gt;More.&lt;/p&gt;'
    emptyp = b(4, 'Empty p', None); emptyp['desc'] = desc(PLOT) + '<p></p><p>More text.</p>'
    md = b(5, 'Markdown', None); md['desc'] = desc(PLOT) + ' See [the map](https://example.org/map).'
    clean = b(6, 'Clean', PLOT + ' Swords &amp; Sorcery.')
    F.audit([lit, amp, tags, emptyp, md, clean])
    assert fl(lit, 'html:literal_newline')['helper'] == 'book_step:build_description'
    assert fl(amp, 'html:double_entity')['helper'] is None
    assert 'html:escaped_tags' in flags(tags) and 'html:empty_paragraph' in flags(emptyp) and 'html:markdown_link' in flags(md)
    assert not clean['flags']


def test_kept_by_last_run_is_no_helper():
    bk = b(1, 'First Meetings', '')
    side = {'summary_index': idx(A1=('First Meetings', PLOT)),
            'journal': {bk['key']: ('2026-12-06T16:20:53', 'ratings', bk['desc'])},
            'last_run': {bk['key']: {'parts': {'Audible', 'Hardcover'}, 'hc': None, 'aud': None, 'dry': False, 'ts': '2026-12-07T01:30:57'}}}
    F.audit([bk], side)
    f = fl(bk, 'text:empty')
    assert f['helper'] is None and 'last run kept' in f['note']
    side['journal'][bk['key']] = ('2026-12-08T00:00:00', 'ratings', bk['desc'])   # written after the run: the next run decides again
    F.audit([bk], side)
    assert fl(bk, 'text:empty')['helper'] == 'book_step:audible_wins'


def test_parse_last_run_and_settings(tmp_path):
    e = {'dry_run': False, 'ts': '2026-12-04T07:00:00+00:00', 'log': [
        "✅ Hardcover via cache: 'Morning Star' (Count: 2963, Rating: 4.45) https://hardcover.app/books/morning-star",
        '-> ✅ SUCCESS: ratings block (Audible, Hardcover)']}
    r = F.parse_last_run(e)
    assert r['parts'] == {'Audible', 'Hardcover'} and r['hc'] == (2963, 4.45) and not r['dry']
    assert F.parse_last_run({'log': ['-> ✅ Description already up to date (no ratings)']})['parts'] == set()
    assert F.parse_last_run({'log': []})['parts'] is None
    (tmp_path / 'settings.json').write_text(json.dumps({'RATING_POSITION': 'bottom', 'RATING_ORDER': 'hardcover,audible', 'API_TOKEN': 'x'}))
    assert F.load_settings(str(tmp_path)) == {'position': 'bottom', 'order': ['Hardcover', 'Audible']}


def test_judgement_complete():
    for g, (j, txt) in F.JUDGEMENT.items():
        assert j in ('error', 'check', 'fine') and txt and g.split(':')[0] in ('text', 'lang', 'other', 'src', 'block', 'html')


def test_run_audit_on_slim_db(tmp_path):
    db = tmp_path / 'slim.sqlite'
    con = sqlite3.connect(db)
    con.executescript("""
      CREATE TABLE libraryItems (id, libraryId, mediaId, mediaType, relPath, isMissing);
      CREATE TABLE books (id, title, subtitle, language, tags, asin, narrators, duration, genres, publishedYear, publisher, description);
      CREATE TABLE bookSeries (bookId, seriesId, sequence); CREATE TABLE series (id, name);
      CREATE TABLE bookAuthors (bookId, authorId, createdAt); CREATE TABLE authors (id, name);""")
    con.execute("INSERT INTO libraryItems VALUES ('i1', 'LIB', 'b1', 'book', 'A/x', 0), ('i2', 'LIB', 'b2', 'book', 'A/y', 0), "
                "('i3', 'LIB', 'b3', 'book', 'A/z', 1), ('i4', 'OTHER', 'b4', 'book', 'A/w', 0)")
    con.execute("INSERT INTO books VALUES ('b1', 'Empty', '', 'English', '[]', 'X1', '[]', 3600, '[]', NULL, '', ?), "
                "('b2', 'Fine', '', 'English', '[]', 'X2', '[]', 3600, '[]', NULL, '', ?), "
                "('b3', 'Missing', '', 'English', '[]', 'X3', '[]', 3600, '[]', NULL, '', ''), "
                "('b4', 'Other lib', '', 'English', '[]', 'X4', '[]', 3600, '[]', NULL, '', '')", (desc(''), desc(PLOT)))
    con.commit(); con.close()
    data = tmp_path / 'data'; data.mkdir()
    (data / 'summary_index.json').write_text(json.dumps(idx(X1=('Empty', PLOT2), X2=('Fine', PLOT))))
    (data / 'results.json').write_text(json.dumps({'LIB_i2': {'dry_run': False, 'ts': '2026-12-02T00:00:00', 'log': [
        "✅ Hardcover via cache: 'Fine' (Count: 50, Rating: 4.04) https://hardcover.app/books/fine", '-> ✅ SUCCESS: ratings block (Audible, Hardcover)']}}))
    (data / 'changes.jsonl').write_text(json.dumps({'key': 'LIB_i1', 'field': 'description', 'old': None, 'new': desc(PLOT2), 'source': 'ratings',
                                                    'dry_run': True, 'ts': '2026-11-01'}) + '\nnot json\n')
    books, skipped, groups = F.run_audit(str(db), str(data), 'LIB')
    assert {x['title'] for x in books} == {'Empty', 'Fine'} and skipped['missing'] == 1
    e = next(x for x in books if x['title'] == 'Empty')
    assert fl(e, 'text:empty')['helper'] == 'book_step:audible_wins'   # the dry-run write is no journal entry
    assert not next(x for x in books if x['title'] == 'Fine')['flags']
    assert set(groups) == {'text:empty'}


def test_refuses_live_db():
    import pytest
    with pytest.raises(SystemExit):
        F.run_audit('/mnt/user/appdata/audiobookshelf/absdatabase.sqlite', '/nonexistent')
