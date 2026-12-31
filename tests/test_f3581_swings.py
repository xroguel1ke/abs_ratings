"""F3581 / F3582: what one run set with a reason is not taken back by the next step or the next run ('Stormbringer' #6, 'Amplitude' without 'Multiverse Space')."""
import pytest
import abs_ratings as A, abs_series as S, ebook_meta as E


@pytest.fixture
def two(monkeypatch):
    monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(A, 'hc_facts', lambda k: {'l_a': {'sp': ['Row Saga', '4']}, 'l_b': {'sp': ['Row Saga', '2']}}.get(k, {})); monkeypatch.setattr(A, 'journal_last', lambda k, f: None)
    E._EBROWS2858.clear(); E._EBROWS2858[E.series_key732('Row Saga')] = {'2': {'b': ('l_b', 'sand', 'english')}, '7': {'c': ('l_c', 'storm', 'english')}}
    yield lambda q, n='Row Saga': E.other_count2858('l_a', {'title': 'Tide', 'language': 'English', 'series': [{'name': n, 'sequence': q}]}, {'series': [{'name': 'Row Saga', 'sequence': '2'}]})
    E._EBROWS2858.clear()


def test_f3581_the_books_own_number_stays(two):
    s = lambda q: [{'name': 'Row Saga', 'sequence': q}]
    assert two('6') == s('6')                              # no journal is needed for it
    assert two('2') == s(None) and two(None) == s(None)    # the disputed number, none at all
    assert two('7') == s(None)                             # another book stands there
    assert two('6', 'Another Row') == s(None)              # a number of another row says nothing


def test_f3581_the_twin_step_writes_nothing(two, monkeypatch):
    em = {'title': 'Tide', 'language': 'English', 'series': [{'name': 'Row Saga', 'sequence': '6'}]}; am = {'title': 'Tide', 'series': [{'name': 'Row Saga', 'sequence': '2'}]}
    monkeypatch.setattr(E, 'ebook_updates', lambda *a, **k: ({'series': [dict(x) for x in am['series']]}, [])); monkeypatch.setattr(__import__('twin_rows'), 'kept', lambda *a: a[-1])
    assert 'series' not in E.twin_up1092('l', {'id': 'a', 'media': {'tags': []}}, em, am, 'x_y', {})[0]


@pytest.fixture
def shelf(monkeypatch):
    monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(A, 'LIBRARY_IDS', ['AU']); monkeypatch.setattr(A, 'RESULTS', {'AU_t': {'status': 'ok'}}); monkeypatch.setattr(E, 'lib_series_names732', lambda l: frozenset())
    p = '/{}/Ada Quill/Wide Space/03 - Tide'; tw = {'id': 't', 'path': p.format('audiobooks'), 'media': {'metadata': {'title': 'Tide', 'language': 'English', 'seriesName': 'Row Space #3'}}}
    monkeypatch.setattr(E, '_AUDIO_BY750', {('__folder__', E.folder_key739(tw['path'])): ('AU', tw)}); monkeypatch.setattr(E, '_PATH766', {'3': p.format('ebooks')})
    r = lambda i, t, ser: {'id': i, 'lib': 'EB', 'title': t, 'language': 'English', 'path': f'Ada Quill/Wide Space/0{i} - {t}', 'authors': ['Ada Quill'], 'tags': set(), 'series': [{'name': n, 'sequence': q} for n, q in ser]}
    def go():
        w = []; S.fill_folder_series({'abs_update': lambda *a: w.append((a[0], [x['name'] for x in a[3]['series']])) or True, 'dry_run': False}, [r('1', 'Sand', [('Wide Space', '1')]), r('2', 'Storm', [('Wide Space', '2')]), r('3', 'Tide', [('Row Space', '3')])]); return w
    return go, tw


def test_f3582_the_audiobook_decides(shelf, monkeypatch):
    go, tw = shelf; assert go() == []
    added = [('3', ['Row Space', 'Wide Space'])]
    tw['media']['metadata']['seriesName'] = 'Row Space #3, Wide Space #3'; assert go() == added   # it has the series
    tw['media']['metadata']['seriesName'] = 'Row Space #3'; monkeypatch.setattr(A, 'RESULTS', {}); assert go() == added   # the twin step takes nothing from it
    monkeypatch.setattr(A, 'RESULTS', {'AU_t': {'status': 'ok'}}); tw['media']['metadata']['title'] = 'Another Book'; assert go() == added
    tw['media']['metadata']['title'] = 'Tide'; monkeypatch.setattr(E, '_AUDIO_BY750', {('tide', 'quill'): [('AU', tw)]}); assert go() == []   # the audiobook lies in another folder
    monkeypatch.setattr(E, '_AUDIO_BY750', {}); assert go() == added   # no audiobook


def test_f3583_praise_is_no_witness():
    import main_fields as MF
    text = "In John Scalzi's re-imagining of H. Beam Piper's 1962 sci-fi classic Little Fuzzy, Jack Holloway works alone."
    assert not MF.sub_backed('Classic Rock', text, 'Science Fiction') and MF.sub_backed('Classic Rock', 'He plays rock.') and MF.sub_backed('A Classic', text)


def test_f3584_a_novella_between_two_volumes_stops_nothing():
    from test_f3521_review import got, new, SH
    assert got(new('Relics of Eternity', '7', 'Shadow of Terra, Book 0.5')) == {}


def test_f3585_a_refused_year_is_not_asked_in_every_run(monkeypatch):
    y = {'a': None, 'b': '2011', 'c': ''}; monkeypatch.setattr(E, 'full', lambda i: {'media': {'metadata': {'publishedYear': y[i]}}})
    assert E.year_refused3585('a') and E.year_refused3585('c') and not E.year_refused3585('b')
    src = open(E.__file__, encoding='utf-8').read(); at = src.index("elif not dry and not A.HC_STATE.get('disabled'): state[it['id']]['ya']"); assert 'or year_refused3585(' in src[at - 260:at]


def test_f3586_the_seconds_of_a_step(monkeypatch):
    import pulse as PU, types
    mod = types.SimpleNamespace(missing_in_series_task=lambda x: x + 1, wait_for_abs_scan=lambda: 1 / 0); clock = iter([0, 5.0, 5.0, 9.0, 10.0, 11.0]); monkeypatch.setattr(PU, 'SECONDS', {}); monkeypatch.setattr(PU, 'STEPS', {('abs_ratings', 'missing_in_series_task'): 'x'}); monkeypatch.setattr(PU, 'TIMED', {'abs_ratings': 'wait_for_abs_scan gone_step', 'no_such_module': 'run'})
    PU.timed(mod); PU.timed(mod); monkeypatch.setattr(PU, 'time', types.SimpleNamespace(monotonic=lambda: next(clock)))
    assert mod.missing_in_series_task(1) == 2 and mod.missing_in_series_task(x=2) == 3
    with pytest.raises(ZeroDivisionError): mod.wait_for_abs_scan()
    assert PU.slow() == 'missing_in_series_task 9 s (2x)'                 # the short one is not named, a step inside itself would count twice


def test_f3586_every_named_step_exists():
    import pulse as PU
    for m, s in PU.TIMED.items():
        for f in s.split(): assert callable(getattr(__import__(m), f, None)), (m, f)


@pytest.mark.parametrize('added, gone', [('2026-12-31T11:00:00+00:00', True), ('2026-12-31T09:00:00+00:00', False), (None, False)])
def test_f3583_a_copy_that_came_later_is_no_witness(monkeypatch, added, gone):
    import datetime, test_f972_hc_subtitle as T, main_fields as MF
    j = {('La_a1', 'subtitle'): {'source': 'hardcover_subtitle', 'old': None, 'new': 'Tercera Muchacha', 'ts': '2026-12-31T10:00:00+00:00'}}; run, _ = T.lib(monkeypatch, T.TG, j); real = MF.run
    def dated(A_, E_, eb, au, *a, **k):
        for _, it in eb:
            if added: it['addedAt'] = datetime.datetime.fromisoformat(added).timestamp() * 1000
        return real(A_, E_, eb, au, *a, **k)
    monkeypatch.setattr(MF, 'run', dated)
    w = run()
    for v in j.values(): v.setdefault('ts', '2026-12-31T12:00:00+00:00')
    assert sorted([*w, *run()]) == ([('a1', {'subtitle': ''}), ('e1', {'subtitle': ''})] if gone else []) and run() == []
