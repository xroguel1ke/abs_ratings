"""Field loop 'publisher / language' (2026-12-08): the offline audit tools/field_audit_pub_lang.py - its groups on synthetic rows, the
helper simulation (book step language / publisher rules, language_consensus), locks, the Audible sources (stored product, snapshot,
journal) and the run on a tiny slim DB (the nightly adapter's path)."""
import json, os, sqlite3, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'tools'))
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
import field_audit_pub_lang as F

L = 'L'


def b(i, title, language='English', publisher='Podium Audio', **kw):
    kw.setdefault('asin', f'A{i}')
    return F.make_book(f'{L}_{i}', title, language, publisher, **kw)


def flags(bk): return {f['flag'] for f in bk['flags']}


def fl(bk, name): return next(f for f in bk['flags'] if f['flag'] == name)


def prod(pub, lang='english'): return {'publisher': pub, 'language': F.lang_name(lang)}


def test_language_forms_and_helpers():
    empty_aud = b(1, 'Empty', '', aud_lang='english')
    und = b(2, 'Und', 'und', aud_lang='german')
    by_author = b(3, 'Author book', None, authors=['Ann Author'])
    others = [b(10 + i, f'Other {i}', 'German', authors=['Ann Author']) for i in range(3)]
    nothing = b(4, 'Nothing', '')
    code = b(5, 'Code', 'eng', aud_lang='english')
    deutsch = b(6, 'Deutsch', 'Deutsch')
    french = b(7, 'French', 'French', aud_lang='french')
    F.audit([empty_aud, und, by_author, nothing, code, deutsch, french] + others)
    assert fl(empty_aud, 'lang:empty')['helper'] == 'book_step:language_from_audible' and fl(empty_aud, 'lang:empty')['should'] == 'English'
    assert fl(und, 'lang:empty')['should'] == 'German'                       # 'und' = no language (F100)
    assert fl(by_author, 'lang:empty')['helper'] == 'book_step:author_language' and fl(by_author, 'lang:empty')['should'] == 'German'
    assert fl(nothing, 'lang:empty')['helper'] is None
    assert fl(code, 'lang:non_canonical')['helper'] == 'book_step:code_spelled_out' and fl(code, 'lang:non_canonical')['should'] == 'English'
    assert fl(deutsch, 'lang:non_canonical')['should'] == 'German'
    assert 'lang:not_library_language' in flags(french)
    assert not any(x['flags'] for x in others)
    for x in (empty_aud, nothing, code, french): assert F.error_flags(x)


def test_language_vs_audible_verdicts():
    abs_wrong = b(1, 'Dune', 'German', narrators=['Scott Brick'], aud_lang='english', aud_title='Dune')
    asin_wrong = b(2, 'Der Wüstenplanet', 'German', narrators=['Simon Jäger'], aud_lang='english', aud_title='Dune')
    unclear = b(3, 'Blood Moon', 'English', aud_lang='german', aud_title='Blood Moon')
    same = b(4, 'Same', 'English', aud_lang='english')
    snap = b(5, 'Snapshot only', 'English', asin='S5')
    F.audit([abs_wrong, asin_wrong, unclear, same, snap], {'products': {'S5': prod('X', 'german')}})
    assert fl(abs_wrong, 'lang:abs_wrong_vs_audible')['helper'] == 'book_step:language_from_audible'
    assert fl(asin_wrong, 'lang:asin_other_language')['helper'] == 'book_step:asin_other_language'
    assert flags(unclear) == {'lang:vs_audible_unclear'} and not F.error_flags(unclear)
    assert not same['flags']
    assert 'snapshot' in fl(snap, 'lang:vs_audible_unclear')['note']       # no stored product: nothing decides
    locked = b(6, 'Dune', 'German', narrators=['Scott Brick'], aud_lang='english', tags={'lock_language'})
    F.audit([locked])
    assert not locked['flags'] and locked['lang_locked']


def test_series_mixed_language():
    s = [{'name': 'Pern', 'sequence': '1'}]
    en = [b(10 + i, f'Pern {i}', 'English', narrators=['Mel Foster'], series=s) for i in range(3)]
    odd = b(1, 'The Dolphins of Pern', 'German', narrators=['Mel Foster'], series=s)
    F.audit(en + [odd])
    assert fl(odd, 'lang:series_mixed')['helper'] == 'series_task:language_consensus' and fl(odd, 'lang:series_mixed')['should'] == 'English'
    assert not any(x['flags'] for x in en)
    en2 = [b(10 + i, f'Pern {i}', 'English', narrators=['Mel Foster'], series=s) for i in range(3)]
    other_narr = b(2, 'Pern DE', 'German', narrators=['Hans Sprecher'], series=s)
    F.audit(en2 + [other_narr])
    assert 'lang:series_mixed' not in flags(other_narr)                    # no shared narrator: a translation
    full_cast = b(3, 'Pern FC', 'German', narrators=['Full Cast'], series=s)
    en3 = [b(10 + i, f'Pern {i}', 'English', narrators=['Full Cast'], series=s) for i in range(3)]
    F.audit(en3 + [full_cast])
    assert 'lang:series_mixed' not in flags(full_cast)                     # F249: Full Cast is no shared narrator


def test_title_language():
    hint = b(1, 'Die Chroniken von Waldsee', 'English', series=[{'name': 'Die Chroniken von Waldsee', 'sequence': '1'}])
    maybe = b(2, 'Königsmörder', 'English')
    english = b(3, 'The Way of Kings', 'English')
    die_hard = b(4, 'Die Hard', 'English')
    en_on_de = b(5, 'The Lord of the Rings', 'German')
    de_on_de = b(6, 'Der Name des Windes', 'German')
    F.audit([hint, maybe, english, die_hard, en_on_de, de_on_de])
    assert 'lang:german_title_on_english' in flags(hint) and F.error_flags(hint)
    assert flags(maybe) == {'lang:german_title_on_english_maybe'} and not F.error_flags(maybe)
    assert not english['flags'] and not die_hard['flags'] and not de_on_de['flags']
    assert flags(en_on_de) == {'lang:english_title_on_german'}


def test_store_not_preferred():
    uk = b(1, 'UK', 'English', aud_lang='english', domain='www.audible.co.uk')
    com = b(2, 'US', 'English', aud_lang='english', domain='www.audible.com')
    de = b(3, 'DE auf com', 'German', aud_lang='german', domain='www.audible.com')
    F.audit([uk, com, de])
    assert fl(uk, 'store:not_preferred')['should'] == 'www.audible.com' and not com['flags']
    assert fl(de, 'store:not_preferred')['should'] == 'www.audible.de' and not F.error_flags(de)


def test_publisher_empty_and_value_repairs():
    fill = b(1, 'Fill', publisher='', aud_lang='english', duration=36000, runtime=36100)
    other_rec = b(2, 'Other recording', publisher=None, aud_lang='english', duration=36000, runtime=40000)
    nosrc = b(3, 'No source', publisher='')
    ph = b(4, 'Placeholder', publisher='ZZZ – Series Advisor Placeholder')
    ent = b(5, 'Entity', publisher='Atmende B&uuml;cher GmbH', language='German')
    sp = b(6, 'Space', publisher='Brilliance Audio ')
    junk = b(7, 'Junk', publisher='Tantor Audio 2019')
    cd = b(8, 'CD', publisher='Oakhill Publishing (CD)')
    side = {'products': {'A1': prod('Podium Audio'), 'A2': prod('Podium Audio')}}
    F.audit([fill, other_rec, nosrc, ph, ent, sp, junk, cd], side)
    assert fl(fill, 'pub:empty_audible_has')['helper'] == 'book_step:publisher_fill' and fl(fill, 'pub:empty_audible_has')['should'] == 'Podium Audio'
    assert fl(other_rec, 'pub:empty_audible_has')['helper'] is None
    assert flags(nosrc) == {'pub:empty_no_source'} and not F.error_flags(nosrc)
    assert fl(ph, 'pub:placeholder')['helper'] == 'book_step:publisher_placeholder'
    assert fl(ent, 'pub:html_or_spaces')['helper'] == 'book_step:publisher_html' and fl(ent, 'pub:html_or_spaces')['should'] == 'Atmende Bücher GmbH'
    assert fl(sp, 'pub:html_or_spaces')['helper'] == 'book_step:publisher_spaces'
    assert 'pub:junk' in flags(junk) and 'pub:junk' in flags(cd)


def test_publisher_print_people_foreign():
    pp = b(1, 'Casual Farming 3', publisher='Independently Published')
    pp2 = b(2, 'Robots and Empire', publisher='Independently Published')
    people = b(3, 'Stain', publisher='Jeff Hays, Annie Ellicott, Justin James', narrators=['Jeff Hays', 'Annie Ellicott', 'Justin James'])
    people_aud = b(4, 'Stain 2', publisher='Jeff Hays, Annie Ellicott', narrators=['Jeff Hays', 'Annie Ellicott'])
    self_pub = b(5, 'Own', publisher='Will Wight', authors=['Will Wight'])
    panini = b(6, 'Spice and Wolf 7', publisher='Panini España')
    jai = b(7, 'Shannara', publisher="J'ai Lu", aud_lang='english', narrators=['Scott Brick'])
    atmende = b(8, "The Griffin's Feather", publisher='Atmende Bücher GmbH')
    nosrc = b(9, 'Lonely', publisher='Hayabusa')
    de_book = b(10, 'Deutsch', 'German', publisher='Der Hörverlag')
    side = {'products': {'A1': prod('Wolfe Locke'), 'A4': prod('Jeff Hays, Annie Ellicott'), 'A6': prod('Yen Audio'),
                         'A7': prod('Random House Audio'), 'A8': prod('Atmende Bücher GmbH'), 'A10': prod('Der Hörverlag', 'german')}}
    F.audit([pp, pp2, people, people_aud, self_pub, panini, jai, atmende, nosrc, de_book], side)
    assert fl(pp, 'pub:print_placeholder')['should'] == 'Wolfe Locke'
    assert flags(pp2) == {'pub:print_placeholder_no_source'}
    assert 'pub:people_list' in flags(people) and not people_aud['flags'] and not self_pub['flags']
    assert fl(panini, 'pub:foreign_edition')['helper'] is None                    # the step's word list misses 'España'
    assert fl(jai, 'pub:foreign_edition')['helper'] == 'book_step:publisher_foreign_edition'
    assert not atmende['flags'] and not de_book['flags']                          # Audible's own value
    assert flags(nosrc) == {'pub:foreign_edition_no_source'}


def test_publisher_vs_audible_and_replaced_asin():
    spelling = b(1, 'Spelling', publisher='HarperVoyager')
    imprint = b(2, 'Imprint', publisher='Tantor Media Inc')
    listed = b(3, 'Mushoku', publisher='Seven Seas Entertainment')
    other = b(4, 'Other', publisher='Wizards of the Coast')
    replaced = b(5, 'Replaced', publisher='Old House Audio', asin='NEW')
    journal_only = b(6, 'Journal', publisher='', asin='J6')
    moved = b(7, 'Moved', publisher='', asin='J7')
    side = {'products': {'A1': prod('Harper Voyager'), 'A2': prod('Tantor Audio'), 'A3': prod('Seven Seas Entertainment, Seven Seas Siren'),
                         'A4': prod('Audible Studios'), 'NEW': prod('New House Audio')},
            'journal': {replaced['key']: [('2026-11-01T00:00', 'publisher', 'audible_meta', None, 'Old House Audio'),
                                          ('2026-11-20T00:00', 'asin', 'asin_search', 'OLD', 'NEW')],
                        journal_only['key']: [('2026-11-01T00:00', 'publisher', 'audible_meta', 'X', 'Journal Audio')],
                        moved['key']: [('2026-11-01T00:00', 'publisher', 'audible_meta', None, 'Gone Audio'),
                                       ('2026-11-02T00:00', 'asin', 'asin_search', 'J0', 'J7')]}}
    F.audit([spelling, imprint, listed, other, replaced, journal_only, moved], side)
    assert flags(spelling) >= {'pub:vs_audible_spelling'} and not any(f['flag'] == 'pub:vs_audible_spelling' for f in F.error_flags(spelling))
    assert flags(imprint) == {'pub:vs_audible_imprint'} and flags(listed) == {'pub:vs_audible_imprint'}
    assert fl(other, 'pub:vs_audible_other')['should'] == 'Audible Studios?' and not F.error_flags(other)
    assert fl(replaced, 'pub:from_replaced_asin')['should'] == 'New House Audio' and F.error_flags(replaced)
    assert fl(journal_only, 'pub:empty_audible_has')['should'] == 'Journal Audio'
    assert flags(moved) == {'pub:empty_no_source'}                               # the write was for an earlier ASIN


def test_publisher_variants():
    lib = [b(10 + i, f'P{i}', publisher='Podium Audio') for i in range(3)]
    pub_var = b(1, 'Pub', publisher='Podium Publishing')
    case = b(2, 'Case', publisher='STAB Publishing,LLC', asin='-')
    case_lib = [b(20 + i, f'S{i}', publisher='STAB Publishing, LLC', asin='-') for i in range(2)]
    mixed = b(3, 'Tantor', publisher='Tantor Media Inc')
    ace = b(4, 'Bound', publisher='Ace Books', asin='-')
    ace_lib = [b(30 + i, f'Ace{i}', publisher='Ace', asin='-') for i in range(2)]
    side = {'products': {'X1': prod('Podium Audio'), 'X2': prod('Tantor Audio'), 'X3': prod('Tantor Media')}}
    F.audit(lib + [pub_var, case, mixed, ace] + case_lib + ace_lib, side)
    assert fl(pub_var, 'pub:variant_audible_consistent')['should'] == 'Podium Audio?' and not F.error_flags(pub_var)
    assert fl(case, 'pub:variant_spelling')['should'] == 'STAB Publishing, LLC' and F.error_flags(case)
    assert flags(mixed) == {'pub:variant_audible_mixed'}
    assert flags(ace) == {'pub:variant_unknown'}
    assert not any(x['flags'] for x in lib + case_lib + ace_lib)


def test_locks_per_field():
    for t in ('lock_publisher', 'lock_all', 'lock_metadata'):
        bk = b(1, 'Locked', 'eng', publisher='', tags={t})
        F.audit([bk])
        assert 'pub:empty_no_source' not in flags(bk) and bk['pub_locked']
        assert ('lang:non_canonical' in flags(bk)) == (t == 'lock_publisher')


def test_judgement_complete():
    for g, (j, txt) in F.JUDGEMENT.items():
        assert j in ('error', 'check', 'fine') and txt and g.split(':')[0] in ('lang', 'pub', 'store')


def test_run_audit_on_slim_db(tmp_path):
    db = tmp_path / 'slim.sqlite'
    con = sqlite3.connect(db)
    con.executescript("""
      CREATE TABLE libraryItems (id, libraryId, mediaId, mediaType, relPath, isMissing);
      CREATE TABLE books (id, title, subtitle, language, tags, asin, narrators, duration, genres, publishedYear, publisher);
      CREATE TABLE bookSeries (bookId, seriesId, sequence); CREATE TABLE series (id, name);
      CREATE TABLE bookAuthors (bookId, authorId, createdAt); CREATE TABLE authors (id, name);""")
    con.execute("INSERT INTO libraryItems VALUES ('i1', 'LIB', 'b1', 'book', 'A/x', 0), ('i2', 'LIB', 'b2', 'book', 'A/y', 0), "
                "('i3', 'LIB', 'b3', 'book', 'A/z', 1), ('i4', 'OTHER', 'b4', 'book', 'A/w', 0)")
    con.execute("INSERT INTO books VALUES ('b1', 'No Pub', '', 'eng', '[]', 'X1', '[\"N\"]', 3600, '[]', NULL, ''), "
                "('b2', 'Fine', '', 'English', '[]', 'X2', '[]', 3600, '[]', '1990', 'Podium Audio'), "
                "('b3', 'Missing', '', '', '[]', 'X3', '[]', 3600, '[]', NULL, ''), "
                "('b4', 'Other lib', '', '', '[]', 'X4', '[]', 3600, '[]', NULL, '')")
    con.commit(); con.close()
    data = tmp_path / 'data'; data.mkdir()
    (data / 'source_state.json').write_text(json.dumps({
        'LIB_i1': {'aud': {'asin': 'X1', 'title_raw': 'No Pub', 'runtime_sec': 3600, 'narrators_raw': ['N'], 'domain': 'www.audible.com',
                           'meta_raw': {'language': 'english', 'series': []}}},
        'LIB_i2': {'aud': {'asin': 'WRONG', 'title_raw': 'Fine', 'runtime_sec': 3600, 'domain': 'www.audible.de',
                           'meta_raw': {'language': 'german', 'series': []}}}}))
    (data / 'changes.jsonl').write_text(json.dumps({'key': 'LIB_i1', 'field': 'publisher', 'old': None, 'new': 'Dry Audio', 'source': 'audible_meta',
                                                    'dry_run': True, 'ts': '2026-11-01'}) + '\nnot json\n')
    prods = tmp_path / 'aud_products_x.json'
    prods.write_text(json.dumps({'X1': {'publisher_name': 'Tantor Audio ', 'language': 'english'},
                                 'X2': {'publisher_name': 'Podium Audio', 'language': 'english'}}))
    books, skipped, groups = F.run_audit(str(db), str(data), 'LIB', str(prods))
    assert {x['title'] for x in books} == {'No Pub', 'Fine'} and skipped['missing'] == 1 and skipped['snapshot_products'] == 2
    nb = next(x for x in books if x['title'] == 'No Pub')
    assert fl(nb, 'pub:empty_audible_has')['should'] == 'Tantor Audio' and fl(nb, 'pub:empty_audible_has')['helper'] == 'book_step:publisher_fill'
    assert fl(nb, 'lang:non_canonical')['helper'] == 'book_step:code_spelled_out'
    fine = next(x for x in books if x['title'] == 'Fine')
    assert not fine['flags'] and fine['aud'] == {}                               # another ASIN's product is not used (F480)
    assert set(groups) == {'pub:empty_audible_has', 'lang:non_canonical'}
    books2, skipped2, _ = F.run_audit(str(db), str(data), 'LIB', '')            # no snapshot: the dry-run journal write is no source
    assert skipped2['snapshot_products'] == 0
    assert 'pub:empty_no_source' in flags(next(x for x in books2 if x['title'] == 'No Pub'))


def test_refuses_live_db():
    import pytest
    with pytest.raises(SystemExit):
        F.run_audit('/mnt/user/appdata/audiobookshelf/absdatabase.sqlite', '/nonexistent')
