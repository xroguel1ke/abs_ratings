"""Undefined-name checker via symtable (review process 2026-12-06): for every function scope, report names resolved as implicit
globals that are not bound at module level nor builtins; also names read at module level that are never bound.
XCHECK=1 adds the cross-module check: local_module.attr and 'from local_module import name' must exist in that module.
Usage: [XCHECK=1] python tools/namecheck.py file.py [...]   (exit 1 when anything is reported; tests/test_namecheck.py runs it)"""
import ast, builtins, os, symtable, sys


def _bound(t, names):
    """names assigned / imported at module level + names declared global and assigned inside functions"""
    names |= {s.get_name() for s in t.get_symbols() if s.is_assigned() or s.is_imported() or s.is_namespace() or s.is_declared_global()}
    def cg(tt):
        for s in tt.get_symbols():
            if s.is_declared_global() and s.is_assigned(): names.add(s.get_name())
        for c in tt.get_children(): cg(c)
    cg(t)
    return names


def check(path):
    src = open(path, encoding='utf-8').read()
    top = symtable.symtable(src, path, 'exec')
    tree = ast.parse(src)
    star = any(isinstance(n, ast.ImportFrom) and any(a.name == '*' for a in n.names) for n in ast.walk(tree))
    modnames = _bound(top, set())
    bi = set(dir(builtins)) | {'__file__', '__name__', '__doc__', '__builtins__', '__spec__', '__loader__', '__package__', '__path__'}
    lines = {}
    for n in ast.walk(tree):
        if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load): lines.setdefault(n.id, []).append(n.lineno)
    hits = []
    def walk(t, chain):
        for s in t.get_symbols():
            n = s.get_name()
            if t.get_type() == 'module':
                if s.is_referenced() and n not in modnames and n not in bi: hits.append((n, 'module'))
                continue
            if s.is_referenced() and s.is_global() and n not in modnames and n not in bi: hits.append((n, chain + '.' + t.get_name()))
        for c in t.get_children(): walk(c, chain + ('.' + t.get_name() if t.get_type() != 'module' else ''))
    walk(top, '')
    return [f"{path}: {n!r} in {where} lines={sorted(set(lines.get(n, [])))[:8]}" + (" (star import present)" if star else "")
            for n, where in sorted(set(hits))]


def modbound(path):
    return _bound(symtable.symtable(open(path, encoding='utf-8').read(), path, 'exec'), set())


def xcheck(path, root='.'):
    tree = ast.parse(open(path, encoding='utf-8').read())
    alias, out, cache = {}, [], {}
    for n in ast.walk(tree):
        if isinstance(n, ast.Import):
            for a in n.names:
                f = os.path.join(root, a.name.replace('.', '/') + '.py')
                if os.path.exists(f): alias[a.asname or a.name] = f
        elif isinstance(n, ast.ImportFrom) and n.module and n.level == 0:
            f = os.path.join(root, n.module.replace('.', '/') + '.py')
            if os.path.exists(f):
                b = cache.setdefault(f, modbound(f))
                out += [f"{path}:{n.lineno}: from {n.module} import {a.name} -> not bound there" for a in n.names if a.name != '*' and a.name not in b]
    for n in ast.walk(tree):
        if isinstance(n, ast.Attribute) and isinstance(n.value, ast.Name) and n.value.id in alias and isinstance(n.ctx, ast.Load):
            f = alias[n.value.id]
            if n.attr not in cache.setdefault(f, modbound(f)): out.append(f"{path}:{n.lineno}: {n.value.id}.{n.attr} -> not bound in {f}")
    return out


def main(paths, xc=None, root='.'):
    hits = [h for p in paths for h in check(p)]
    if xc if xc is not None else os.environ.get('XCHECK'): hits += [h for p in paths for h in xcheck(p, root)]
    return hits


if __name__ == '__main__':
    found = main(sys.argv[1:])
    for h in found: print(h)
    sys.exit(1 if found else 0)
