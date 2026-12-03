"""F362 lint: a trailing comment must not swallow code. Twice in round 6-16 a '# Fxxx' comment written into a one-line dict / call
swallowed the keys / arguments after it (review badges, Tie-In theme tags, a genre write). Flags trailing comments that look like code
(a quoted key followed by ':' and a value, x['key'], f'{...}', abs_update( ...). Known prose comments are listed below."""
import io, os, re, tokenize

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')
FILES = ['abs_ratings.py', 'abs_series.py', 'abs_apply.py', 'abs_undo.py', 'chapter_check.py', 'chapter_audio.py', 'missing_series.py',
         'source_state.py', 'webui/core.py', 'webui/app.py']
CODE_IN_COMMENT = re.compile(r"""['"][^'"]{1,60}['"]\s*:\s*(len\(|['"\[{]|\w+\()|\w\[['"]\w+['"]\]|f['"]\{|\)\s*:\s*$|\babs_update\(""")
ALLOWED = {  # prose that only looks like code
    '# {library: {"alias name": "series name"}} (editable)',
    "# {'day': 'YYYY-MM-DD' (UTC), 'requests': n}",
    "# 'same BOOK' (another recording may be 12-16 % longer):",
    "# F128 (user 2026-12-01): {key: {'genres': [genre keys], 'tags': [tags]}} you removed on the review list",
    "# {asin: {'ts': iso, 'extra': [...]}}: series of other recordings (30 days)",
    "# {'series': [(name, number)]} of the book being looked up (set by the caller, per thread)",
    "# 'Humor & Satire': 'Space 1969' 2026-11-27",
}


def test_no_trailing_comment_swallows_code():
    bad = []
    for f in FILES:
        src = open(os.path.join(ROOT, f), encoding='utf-8').read(); lines = src.split('\n')
        for tok in tokenize.generate_tokens(io.StringIO(src).readline):
            if tok.type != tokenize.COMMENT or not lines[tok.start[0] - 1][:tok.start[1]].strip(): continue
            if CODE_IN_COMMENT.search(tok.string) and tok.string.strip() not in ALLOWED: bad.append(f"{f}:{tok.start[0]}: {tok.string[:120]}")
    assert not bad, 'a trailing comment looks like swallowed code:\n' + '\n'.join(bad)
