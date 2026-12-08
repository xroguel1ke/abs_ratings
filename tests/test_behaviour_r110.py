"""Field loop 'series name + number' (2026-12-08): the offline series audit tools/field_audit_series.py - its groups on synthetic rows."""
import os, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'tools'))
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
import field_audit_series as F

L = 'L'


def b(i, title, rel, series=(), aud=(), **kw):
    return F.make_book(f'{L}_{i}', title, rel, series, aud, **kw)


def flags(bk): return {f['flag'] for f in bk['flags']}


def run(*books, extra=None):
    books = list(books)
    groups = F.audit(books, extra or {})
    groups.pop('_helpers', None)
    return groups


def test_sub_series_got_the_umbrella_number_is_an_error():
    # Rain Wild Chronicles #10 (= Realm of the Elderlings' number) while folder 01 and Audible say #1
    bk = b(1, 'Dragon Keeper', 'Robin Hobb/The Rain Wild Chronicles/01 - Dragon Keeper {S}',
           [('The Rain Wild Chronicles', '10'), ('Realm of the Elderlings', '10')], [('The Rain Wild Chronicles', '1'), ('Realm of the Elderlings', '10')])
    run(bk)
    assert 'num_vs_audible:folder_agrees_audible' in flags(bk)
    assert [f['flag'] for f in F.error_flags(bk)] == ['num_vs_audible:folder_agrees_audible']


def test_user_numbering_and_own_folder_order_are_no_error():
    ao = b(1, 'Armageddon', 'Travis Bagwell/Awaken Online/06 - Armageddon {D}', [('Awaken Online', '6')], [('Awaken Online', '10')])
    own = b(2, 'The Heroes', 'Joe Abercrombie/First Law World/05 - The Heroes {S}', [('First Law World', '5')], [('First Law World', '2')])
    run(ao, own)
    assert flags(ao) == {'num_vs_audible:user_decided'} and not F.error_flags(ao)
    assert flags(own) == {'num_vs_audible:folder_agrees_abs'} and not F.error_flags(own)


def test_recording_not_proven_is_only_a_check():
    bk = b(1, 'X', 'A/S/01 - X', [('S', '4')], [('S', '1')], same_rec=False)
    run(bk)
    assert flags(bk) == {'num_vs_audible:other_recording'} and not F.error_flags(bk)


def test_two_series_names_of_one_series_on_one_book():
    books = [b(1, 'Alcatraz versus the Evil Librarians', 'BS/Alcatraz versus the Evil Librarians/01 - Alcatraz',
               [('Alcatraz versus the Evil Librarians', '1'), ('Alcatraz vs. the Evil Librarians', '1')], [('Alcatraz versus the Evil Librarians', '1')])]
    books += [b(i, f'T{i}', f'BS/Alcatraz versus the Evil Librarians/0{i} - T{i}', [('Alcatraz versus the Evil Librarians', str(i))]) for i in (2, 3)]
    run(*books)
    assert 'dup_series:on_same_book' in flags(books[0])
    assert not any(f['flag'].startswith('dup_series') for x in books[1:] for f in x['flags'])


def test_two_abs_series_split_and_kept_apart():
    a = [b(i, f'T{i}', f'A/Champion/0{i} - T{i}', [('Champion', str(i))]) for i in (1, 2)]
    c = [b(i, f'T{i}', f'A/Champion/0{i} - T{i}', [('The Champion Saga', str(i))]) for i in (3, 4)]
    run(*a, *c)
    hits = [x for x in a + c if 'dup_series:split' in flags(x)]
    assert len(hits) == 2 and all(next(f for f in x['flags'] if f['flag'] == 'dup_series:split')['helper'] == 'find_merges' for x in hits)
    a2 = [F.make_book(x['key'], x['title'], x['rel'], [(s['name'], s['sequence']) for s in x['series']]) for x in a + c]
    dec = {'series|L|The Champion Saga->Champion': {'action': 'keep'}, 'series|L|Champion->The Champion Saga': {'action': 'keep'}}
    run(*a2, extra={'decisions': dec})
    assert any('dup_series:kept_apart' in flags(x) for x in a2) and not any(F.error_flags(x) for x in a2)


def test_decimal_mismatch_with_the_folder_is_a_check():
    bk = b(1, "The Assassin's Blade", 'SJM/Throne of Glass/0.5 - The Assassin\'s Blade {E}', [('Throne of Glass', '0.1')], [('Throne of Glass', '0.1 - 0.5')])
    run(bk)
    assert flags(bk) == {'num_vs_folder:decimal'} and not F.error_flags(bk)


def test_number_in_another_series_folder():
    books = [b(i, f'O{i}', f'TW/Osten Ard/0{i} - O{i}', [('Osten Ard', str(i))]) for i in (1, 2, 3)]
    ss = b(9, 'The Splintered Sun', "TW/Flan's Crows/01 - The Splintered Sun {J}", [('Osten Ard', None)])
    run(*books, ss)
    assert {'missing_number:folder_is_other_series', 'folder_other_series:folder_not_a_series'} <= flags(ss)
    assert not F.error_flags(ss)


def test_missing_number_from_the_folder_names_fill_folder_numbers():
    books = [b(i, f'T{i}', f'A/Saga X/0{i} - T{i}', [('Saga X', str(i))]) for i in (1, 2, 3)]
    gap = b(4, 'T4', 'A/Saga X/04 - T4', [('Saga X', None)])
    run(*books, gap)
    f = next(f for f in gap['flags'] if f['flag'] == 'missing_number:folder_has')
    assert f['helper'] == 'fill_folder_numbers' and F.error_flags(gap)


def test_missing_number_audible_has_and_unnumbered_umbrella():
    um = [b(i, f'C{i}', f'BS/Cosmere/C{i}', [('The Cosmere', None)]) for i in (1, 2, 3)]
    nb = b(5, 'N', 'A/Series N/N', [('Series N', None)], [('Series N', '3')])
    run(*um, nb)
    assert all(flags(x) == {'missing_number:unnumbered_series'} for x in um)
    assert 'missing_number:audible_has' in flags(nb)


def test_number_formats():
    pad = b(1, 'P', 'A/S/01 - P', [('S', '01')])
    lab = b(2, 'Q', 'A/S/02 - Q', [('S', 'Book 2')], [('S', '2')])
    rng = b(3, 'Pack', 'A/S/Pack', [('S', '1-2')])
    run(pad, lab, rng)
    assert next(f for f in pad['flags'] if f['flag'] == 'num_format:zero_padded')['helper'] == 'tidy_series_entries'
    assert next(f for f in lab['flags'] if f['flag'] == 'num_format:label_word')['helper'] == 'book_step:label_word'
    assert 'num_format:range' in flags(rng) and not F.error_flags(rng)


def test_locked_book_is_skipped():
    bk = b(1, 'X', 'A/S/01 - X', [('S', '01')], [('S', '5')], tags=('lock_series',))
    run(bk)
    assert bk['flags'] == []


def test_missing_series_single_book_and_order():
    ms = b(1, 'M', 'A/Saga M/01 - M {N}', [], [('Saga M', '1')])
    gul = b(2, 'Gullivers Reisen', 'Jonathan Swift/Marvel Classics Comics/06 - Gullivers Reisen {G}', [('Marvel Classics Comics', '6')])
    sar = [b(10 + q, f'S{q}', f'GGK/Sarantine Universe/0{q} - S{q}', [('Sarantine Universe', str(q))], year=y) for q, y in ((3, 2004), (5, 2019), (6, 2022), (7, 2016))]
    run(ms, gul, *sar)
    assert 'missing_series:audible_and_folder' in flags(ms) and F.error_flags(ms)
    assert 'single_book_series:numbered_no_audible' in flags(gul) and not F.error_flags(gul)
    assert 'order_vs_year' in flags(sar[3]) and 'series_gap' in flags(sar[0])


def test_name_vs_audible_once_per_series_and_not_when_audible_also_lists_it():
    cr = [b(i, f'C{i}', f'TT/Mark of the Crijik/0{i} - C{i}', [('Mark of the Crijik', str(i))], [('Mark of the Crijik Series', str(i))]) for i in (1, 2)]
    du = b(9, 'Dune', 'FH/Dune/01 - Dune', [('Dune', '1')], [('Dune', '1'), ('The Dune Sequence', '1')])
    run(*cr, du)
    assert 'name_vs_audible:article_suffix' in flags(cr[0]) and not flags(cr[1])
    assert not flags(du)


def test_few_numbered_folder_series_and_outlier():
    tr = b(1, 'Tress', 'BS/Secret Projects/01 - Tress', [("Hoid's Travails", '1')])
    yu = b(2, 'Yumi', 'BS/Secret Projects/03 - Yumi', [("Hoid's Travails", '18')])
    fd = b(3, 'The Fires of December', "BS/Hoid's Travails/03 - The Fires of December", [("Hoid's Travails", '')])
    run(tr, yu, fd)
    assert 'missing_number:folder_few_numbered' in flags(fd) and 'num_outlier' in flags(yu) and not F.error_flags(yu)


def test_chronological_series_is_no_year_order_case():
    sh = [b(i, f'S{i}', f'TB/Shannara (Chronological Order)/0{i} - S{i}', [('Shannara (Chronological Order)', str(i))], year=y) for i, y in ((1, 1997), (2, 1977), (3, 1998))]
    run(*sh)
    assert not any('order_vs_year' in flags(x) for x in sh)
