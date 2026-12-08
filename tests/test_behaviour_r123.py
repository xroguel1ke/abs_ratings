"""Field loop 'year' (2026-12-08): the offline year audit tools/field_audit_year.py - its groups on synthetic rows, the helper
simulation of the book step's Audible year rules, locks, and the run on a tiny slim DB (the nightly adapter's path)."""
import json, os, sqlite3, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'tools'))
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
import field_audit_year as F

L = 'L'


def b(i, title, year, **kw):
    kw.setdefault('asin', f'A{i}')
    return F.make_book(f'{L}_{i}', title, year, **kw)


def flags(bk): return {f['flag'] for f in bk['flags']}


def fl(bk, name): return next(f for f in bk['flags'] if f['flag'] == name)


def test_empty_invalid_and_helpers():
    empty = b(1, 'Empty', None, release='2015-03-01', duration=36000, runtime=36060)
    empty_other = b(2, 'Other recording', '', release='2015-03-01', duration=36000, runtime=40000)
    date = b(3, 'Date', '2016-05-13', release='2019-01-01', duration=3600, runtime=3600)
    junk = b(4, 'Junk', 'April 27, 2018 (07-16-24)', release='2018-04-27', duration=3600, runtime=3600)
    future = b(5, 'Future', str(F.NOW_Y + 1), release='2015-02-10', duration=3600, runtime=3600)
    tiny = b(6, 'Tiny', '0999')
    two = b(7, 'Two digits', '24', release='2024-01-01', duration=3600, runtime=3600)
    F.audit([empty, empty_other, date, junk, future, tiny, two])
    assert fl(empty, 'empty:no_year')['helper'] == 'book_step:fill_from_audible' and fl(empty, 'empty:no_year')['should'] == '2015'
    assert fl(empty_other, 'empty:no_year')['helper'] is None          # 66 min apart: another recording - a GAP
    assert fl(date, 'invalid:text_junk')['helper'] == 'book_step:year_of_date' and fl(date, 'invalid:text_junk')['should'] == '2016'
    assert fl(junk, 'invalid:text_junk')['should'] == '2018'
    assert fl(future, 'invalid:impossible')['helper'] == 'book_step:future_year' and fl(future, 'invalid:impossible')['should'] == '2015'
    assert fl(tiny, 'invalid:impossible')['helper'] is None
    assert 'invalid:impossible' in flags(two)
    for bk in (empty, date, future, tiny):
        assert F.error_flags(bk)


def test_after_audible_release():
    same = b(1, 'Tangled Road', '2024', release='2019-06-01', duration=3600, runtime=3650)
    other = b(2, 'Dolphins', '2014', release='2008-12-29', duration=31700, runtime=39540)
    ok = b(3, 'Older', '1994', release='2008-12-29')
    F.audit([same, other, ok])
    assert fl(same, 'rule:after_audible_release')['helper'] == 'book_step:later_than_release'
    assert fl(other, 'rule:after_audible_release')['helper'] is None and fl(other, 'rule:after_audible_release')['should'] == '<= 2008'
    assert not ok['flags']


def test_locks_skip():
    for t in ('lock_year', 'lock_all', 'lock_metadata'):
        bk = b(1, 'Locked', None, tags={t}, release='2015-01-01')
        F.audit([bk])
        assert not bk['flags'] and bk['locked']
    bk = b(2, 'Genres lock only', None, tags={'lock_genres'}, release='2015-01-01')
    F.audit([bk])
    assert 'empty:no_year' in flags(bk)


def series_books(years, name='Saga', rel=None, lang='English', authors=('Ann Author',), seqs=None):
    out = []
    for i, y in enumerate(years):
        q = (seqs or list(range(1, len(years) + 1)))[i]
        out.append(b(10 + i, f'{name} {q}', str(y), series=[{'name': name, 'sequence': str(q)}], language=lang, authors=list(authors),
                     release=(rel or {}).get(i, f'{y}-05-01')))
    return out


def test_series_late_outlier_audio_year_and_small_gap():
    vols = series_books([2008, 2009, 2013, 2011, 2012], rel={2: '2013-12-10', 3: '2011-01-01', 4: '2012-01-01'})
    F.audit(vols)
    assert 'series:late_outlier_audio_year' in flags(vols[2]) and fl(vols[2], 'series:late_outlier_audio_year')['should'] == '<= 2011'
    assert not any(v['flags'] for i, v in enumerate(vols) if i != 2)
    one = series_books([2015, 2016, 2015, 2020], rel={1: '2016-09-13'})   # only 1 year later: check, not error
    F.audit(one)
    assert 'series:late_outlier' in flags(one[1]) and not F.error_flags(one[1])
    not_audio = series_books([2001, 2014, 2009, 2009], rel={1: '2024-10-15'})   # not the recording's year: check
    F.audit(not_audio)
    assert 'series:late_outlier' in flags(not_audio[1])


def test_series_prequel_and_early_and_disorder():
    vols = series_books([2023, 2022, 2025, 2026], seqs=[0, 1, 2, 3])
    F.audit(vols)
    assert flags(vols[0]) == {'series:prequel_later'}
    assert not vols[1]['flags']                                         # #1 is no outlier next to a later prequel
    early = series_books([2003, 2001, 2005, 2008])
    F.audit(early)
    assert 'series:early_outlier' in flags(early[1]) and not F.error_flags(early[1])
    mixed = series_books([2010, 2005, 2012, 2003, 2015])                # the rest is not in order - no outlier named
    F.audit(mixed)
    assert not any('series:late_outlier_audio_year' in flags(v) for v in mixed)
    two = series_books([2010, 2020])                                    # fewer than 3 volumes: no series check
    F.audit(two)
    assert not any(v['flags'] for v in two)


def test_translation_own_year():
    en = b(1, 'English book', '1993', authors=['Tad Williams'], release='2010-01-01')
    de = series_books([1988, 1990, 1993, 2013], name='Osten Ard', lang='German', authors=('Tad Williams',),
                      rel={0: '2013-02-25', 1: '2013-06-10', 2: '2013-10-28', 3: '2013-11-28'})
    sequel = series_books([2002, 2005, 2008, 2023], name='Eragon', lang='German', authors=('Christopher Paolini',),
                          rel={0: '2005-08-07', 1: '2006-03-01', 2: '2011-12-22', 3: '2023-11-07'})
    for i, v in enumerate(sequel): v['key'] = f'{L}_s{i}'
    en2 = b(2, 'Eragon EN', '2002', authors=['Christopher Paolini'], release='2008-01-01')
    german_author = b(3, 'Die Zwerge 5', '2015', language='German', authors=['Markus Heitz'], release='2015-02-16')
    hc = b(4, 'Furcht 1', '2012', language='German', authors=['Tad Williams'], release='2012-12-13')
    confirmed = b(5, 'HC confirmed', '2012', language='German', authors=['Tad Williams'], release='2012-12-13')
    side = {'hc_skips': {hc['key']: [('2011', 'the Hardcover hit is not close enough to this book (title / edition)')]},
            'journal': {confirmed['key']: [('book_year', '2010', '2012')]}}
    F.audit([en, en2, german_author, hc, confirmed] + de + sequel, side)
    assert 'lang:translation_own_year' in flags(de[3])                  # recorded with its older volumes in 2013
    assert not de[0]['flags']                                           # 1988 != its 2013 recording: the original's year
    assert flags(sequel[3]) == {'lang:translation_own_year_maybe'}      # Murtagh: written later, no evidence -> check only
    assert not german_author['flags']                                   # no English books of the author: a German original
    assert 'lang:translation_own_year' in flags(hc) and 'vs_hc:skipped_differs' in flags(hc)
    assert not confirmed['flags']                                       # the year came from Hardcover (journal book_year)


def test_hc_skips_and_unconfirmed():
    ok = b(1, 'Bone Crossed', '2009', release='2009-02-01')
    bad = b(2, 'Skull Road', '2023', release='2023-03-01')
    same = b(3, 'Same', '2020', release='2020-01-01')
    unc = b(4, 'Audio first?', '2021', release='2021-05-29', hc_status='missing')
    found = b(5, 'Audio first, HC found', '2021', release='2021-05-29', hc_status='found')
    side = {'hc_skips': {ok['key']: [('2010', "later than Audible's release of this recording (2009)")],
                         bad['key']: [('1990', 'it fits none of its editions (1990, 2023)')], same['key']: [('2020', 'lock_year')]}}
    F.audit([ok, bad, same, unc, found], side)
    assert flags(ok) == {'vs_hc:skipped_ok'} and flags(bad) == {'vs_hc:skipped_differs'} and not same['flags']
    assert flags(unc) == {'source:audio_year_unconfirmed'} and not found['flags']
    assert not any(F.error_flags(x) for x in (ok, bad, unc))


def test_earlier_same_number_on_audible():
    bk = b(1, 'Year of the Rogues', '2024', release='2025-06-18', asin='NEW')
    lst = [('NEW', '2', 'English', '2025-06-18'), ('OLD', '2', 'English', '2021-02-24'), ('DE', '2', 'German', '2019-01-01'),
           ('ONE', '1', 'English', '2019-01-01')]
    F.audit([bk], {'members': {'NEW': [('2', 'English', lst)]}})
    f = fl(bk, 'vs_audible:earlier_same_number')
    assert f['should'] == '<= 2021' and 'OLD' in f['note'] and not F.error_flags(bk)


def test_judgement_complete():
    for g, (j, txt) in F.JUDGEMENT.items():
        assert j in ('error', 'check', 'fine') and txt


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
    con.execute("INSERT INTO books VALUES ('b1', 'No Year', '', 'English', '[]', 'X1', '[\"N\"]', 3600, '[]', NULL, ''), "
                "('b2', 'Fine', '', 'English', '[]', 'X2', '[]', 3600, '[]', '1990', ''), "
                "('b3', 'Missing', '', 'English', '[]', 'X3', '[]', 3600, '[]', NULL, ''), "
                "('b4', 'Other lib', '', 'English', '[]', 'X4', '[]', 3600, '[]', NULL, '')")
    con.commit(); con.close()
    data = tmp_path / 'data'; data.mkdir()
    (data / 'source_state.json').write_text(json.dumps({'LIB_i1': {'aud': {'asin': 'X1', 'release': '2012-01-01', 'runtime_sec': 3600,
                                                                             'narrators_raw': ['N']}, 'hardcover': {'st': 'found'}},
                                                        'LIB_i2': {'aud': {'asin': 'WRONG', 'release': '1980-01-01', 'runtime_sec': 3600}}}))
    (data / 'changes.jsonl').write_text(json.dumps({'key': 'LIB_i2', 'field': 'publishedYear', 'old': '2010', 'new': '1990',
                                                    'source': 'book_year', 'dry_run': False}) + '\nnot json\n')
    books, skipped, groups = F.run_audit(str(db), str(data), 'LIB')
    assert {x['title'] for x in books} == {'No Year', 'Fine'} and skipped['missing'] == 1
    nb = next(x for x in books if x['title'] == 'No Year')
    assert fl(nb, 'empty:no_year')['helper'] == 'book_step:fill_from_audible'
    fine = next(x for x in books if x['title'] == 'Fine')
    assert not fine['flags'] and fine['aud'] == {} and fine['hc_year_written']   # another ASIN's product is not used (F480)
    assert set(groups) == {'empty:no_year'}


def test_refuses_live_db():
    import pytest
    with pytest.raises(SystemExit):
        F.run_audit('/mnt/user/appdata/audiobookshelf/absdatabase.sqlite', '/nonexistent')
