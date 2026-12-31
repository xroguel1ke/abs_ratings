"""Every module of this folder goes into the image (Dockerfile) and through the syntax check of the build (docker.yml). 2026-12-31: eleven were missing in the check, ebook_meta.py among them."""
import glob, os, re

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
read = lambda *p: open(os.path.join(ROOT, *p), encoding='utf-8').read()
names = lambda t: set(re.findall(r'(?<!\S)(\w+\.py)(?!\S)', t))


def test_every_module_is_shipped_and_checked():
    here = {os.path.basename(p) for p in glob.glob(os.path.join(ROOT, '*.py'))}; copied = names(re.search(r'^COPY abs_ratings\.py .*$', read('Dockerfile'), re.M)[0]); checked = names(re.search(r'compileall -q (.*)', read('.github', 'workflows', 'docker.yml'))[0])
    assert not here - copied and not copied - here and not copied - checked, (here - copied, copied - here, copied - checked)
