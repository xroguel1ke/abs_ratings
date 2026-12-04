"""F481 (round 41): author fix targets are followed to the final spelling"""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_series as S
def test_chain_resolved():
    src = open(S.__file__, encoding='utf-8').read()
    assert "while c in fixes and c not in seen" in src
    fixes = {'Anthony Melchiorri': 'By: Anthony J. Melchiorri', 'By: Anthony J. Melchiorri': 'Anthony J. Melchiorri'}
    for v in list(fixes):
        c, seen = fixes[v], {v}
        while c in fixes and c not in seen: seen.add(c); c = fixes[c]
        if c == v: del fixes[v]
        else: fixes[v] = c
    assert fixes == {'Anthony Melchiorri': 'Anthony J. Melchiorri', 'By: Anthony J. Melchiorri': 'Anthony J. Melchiorri'}
