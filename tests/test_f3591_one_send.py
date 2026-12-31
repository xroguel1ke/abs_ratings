"""F3591 / F3592 (pkg357a, step 1 of 'one place writes'): abs_update checks, send357 sends; the journal has one reader that knows the whole way of a value within a run ('chain')."""
import json, types
import pytest
import abs_series as S, abs_ratings as A, embed_new as EN, empty_entries as X, scan_memory as SM, weekly_check as W, new_books as NB
import ebook_meta as M

K = 'L_book1'
def line(field, old, new, source, ts='2026-12-30T10:00:00+00:00', **k): return {'run': 'r1', 'ts': ts, 'item': 'book1', 'key': K, 'title': 'T', 'field': field, 'old': old, 'new': new, 'source': source, 'dry_run': False, **k}

WAY = [('Dead Tired 1', 'Dead Tired', 'final_check2660'), ('Dead Tired', 'Dead Tired I', 'ebook_fields733'), ('Dead Tired I', 'Dead Tired 1.', 'series_title_form')]
SINGLE = [line('title', o, n, s) for o, n, s in WAY] + [line('genres', ['A'], ['B'], 'audible_meta'), line('series', [], [{'name': 'Dead Tired', 'sequence': '1'}], 'folder_number')]
CHAIN = [line('title', WAY[0][0], WAY[-1][1], WAY[-1][2], chain=[{'source': s, 'old': o, 'new': n, 'at': '2026-12-30T09:00:00+00:00'} for o, n, s in WAY]), SINGLE[3],
         line('series', [], [{'name': 'Dead Tired', 'sequence': '1'}], 'raw', chain=[{'source': 'folder_number', 'old': [], 'new': [{'name': 'Dead Tired', 'sequence': '1'}]}])]


def put(p, rows, tail=''):
    p.write_text(''.join(json.dumps(r, ensure_ascii=False) + '\n' for r in rows) + tail, encoding='utf-8'); return str(p)

def bare(x): return json.loads(json.dumps(x, default=lambda v: sorted(v) if isinstance(v, set) else str(v)).replace(', "at": "2026-12-30T09:00:00+00:00"', ''))


def test_a_chain_is_read_as_its_steps_text_and_bytes(tmp_path):
    p = put(tmp_path / 'c.jsonl', CHAIN, 'half a li')
    a = [l for l in S.steps357(open(p, encoding='utf-8'))]; b = [l.decode() for l in S.steps357(open(p, 'rb'))]
    assert a == b and a[-1] == 'half a li' and [json.loads(l)['source'] for l in a[:-1]] == ['final_check2660', 'ebook_fields733', 'series_title_form', 'audible_meta', 'folder_number']
    assert all('chain' not in json.loads(l) and json.loads(l)['ts'] == '2026-12-30T10:00:00+00:00' for l in a[:-1])


@pytest.mark.parametrize('bad', [{'chain': 5}, {'chain': []}, {'chain': ['x']}])
def test_an_odd_chain_stays_one_entry(bad):
    l = json.dumps(line('title', 'a', 'b', 'x', **bad)); assert list(S.steps357([l])) == [l]


def test_a_title_that_looks_like_a_chain_is_none():
    l = json.dumps(line('title', 'a', '"chain": [', 'x')); assert list(S.steps357([l])) == [l]


def test_the_word_search_gives_only_the_steps_that_hold_the_word(tmp_path):
    p = put(tmp_path / 'c.jsonl', CHAIN); src = lambda *w: [json.loads(l)['source'] for l in S.journal_lines(p, *w)]
    assert src('"source": "ebook_fields733"') == ['ebook_fields733'] and src('"source": "folder_number"') == ['folder_number'] and len(src(f'"{K}"')) == 5


@pytest.fixture
def two(tmp_path, monkeypatch):
    """The same result from the journal of single steps and from that of chains."""
    monkeypatch.setattr(M, 'A', A); monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, '_undone_ids', lambda: UND)
    UND = set()
    def go(f):
        out = []
        for n, rows in (('changes.jsonl', SINGLE), ('changes.jsonl', CHAIN)):
            p = put(tmp_path / n, rows); monkeypatch.setattr(A, 'CHANGES_FILE', p); out.append(bare(f(p)))
        assert out[0] == out[1], out
        return out[1]
    go.undone = UND
    return go


READERS = {
    'last_writes': lambda p: X.last_writes(A, K),
    'journal849': lambda p: {'|'.join(k): v for k, v in M.journal849([K]).items()},
    'scan_memory': lambda p: [{'|'.join(k): v for k, v in x.items()} for x in SM.journal3564(A, [K])[:2]],
    'first_values': lambda p: {'|'.join(k): v for k, v in M.first_values3546([K]).items() if isinstance(k, tuple)},
    'tool_values': lambda p: {'|'.join(k): v for k, v in M.tool_values837({K: '2026-12-01T00:00:00+00:00'}).items()},
    'weekly': lambda p: {'|'.join(k): v for k, v in W.writes(A, '2026-12-01T00:00:00').items()},
    'number_ours': lambda p: M.number_ours2205(K, 'Dead Tired', M.num('1')),
    'new_books': lambda p: [e for _, e in NB._lines(A, 0, NB._ids([K]))],
}


@pytest.mark.parametrize('name', READERS)
def test_every_reader_sees_the_same(two, name):
    assert two(READERS[name])


@pytest.mark.parametrize('name', ['last_writes', 'journal849', 'new_books'])
def test_an_undone_chain_takes_its_steps_with_it(two, name):
    two.undone.add('r1|book1|title|2026-12-30T10:00:00+00:00'); assert not any(e.get('field') == 'title' for v in ([two(READERS[name])] if name == 'new_books' else two(READERS[name]).values()) for e in v)


def test_swings_and_first_values_of_the_embed(tmp_path):
    emb = line('file_tags', None, 'x', 'embed'); f = lambda rows: EN.journal_values1795(put(tmp_path / 'j', [emb] + rows), [K]); assert f(SINGLE) == f(CHAIN) and f(CHAIN)[K]['values']


@pytest.mark.parametrize('answer, wants', [(200, True), (500, False)])
def test_what_is_sent_is_journaled_and_only_then(monkeypatch, tmp_path, answer, wants):
    sent = []; monkeypatch.setattr(A, 'CHANGES_FILE', str(tmp_path / 'changes.jsonl')); monkeypatch.setattr(A, 'DRY_RUN', False)
    monkeypatch.setattr(A, 'abs_session', types.SimpleNamespace(patch=lambda u, json=None, **k: sent.append(json) or types.SimpleNamespace(status_code=answer, text='')))
    assert A.send357('book1', K, 'T', {'title': 'New', 'subtitle': 'S'}, {'title': 'Old'}, 'x') is wants and sent == [{'metadata': {'title': 'New', 'subtitle': 'S'}}]


def test_the_history_page_knows_every_source_of_an_entry(tmp_path, monkeypatch):
    core = pytest.importorskip('webui.core'); monkeypatch.setattr(core, 'CONFIG_DIR', str(tmp_path)); put(tmp_path / 'changes.jsonl', [*CHAIN, line('title', 'a', 'b', 'applied:review-1'), line('title', 'a', 'b', 'x', chain=[{'source': 'manual', 'old': 'a', 'new': 'c'}, {'source': 'x', 'old': 'c', 'new': 'b'}])])
    n = lambda s: core.history_search(source=s)[1]; assert (n(''), n('script'), n('you')) == (5, 3, 2) and core.sources357(CHAIN[0]) == ['series_title_form', 'final_check2660', 'ebook_fields733', 'series_title_form']
