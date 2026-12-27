"""F2685 ('From a Certain Point of View: The Empire Strikes Back', 40 stories): remove_role_credits took Mark Oshiro, Rob Hart and Michael Moreci off the e-book, then Hank Green and Kiersten White in every run (the twin step put them back
each time). They are 'Contributor' of other anthologies at Hardcover and so stand in role_credits.json; the proof that he wrote THIS book (Audible's list, F676) was known for audiobooks only. Who counts as its author: a name we added with a
proof (co-author from Hardcover F889, the authors of an anthology F1351), whoever stands at the audiobook of the e-book, and whoever a chapter names ('"Hunger" by Mark Oshiro', 'Kickback: K Arsenault Rivera'). Audible's plain list alone is
no proof for an e-book: there the illustrators of the light novels stand like authors (Benio, Tsukasa Kiryu).
Review: so the audiobook's authors prove nothing for a light novel (a new one has the illustrator until its own steps have run), and who is known as the one who draws or translates a series (F868, side_credit868.json) is proven by nothing."""
import logging, re

RE_BY = re.compile(r'(?i)^(?P<what>.*?)(?:\b(?:written )?(?:by|von)\b|(?P<sep>:|\s[-–—]\s))\s*(?P<who>[^:]+?)\W*$')
RE_HELP = re.compile(r'(?i)\b(?:edit\w*|translat\w*|übersetz\w*|illustrat\w*|narrat\w*|read|gelesen|perform\w*|introduc\w*|einleitung|foreword|vorwort|afterword|nachwort|preface|prologue|cover|art|artwork|design\w*|maps?|music|musik|produced|directed|select\w*|compil\w*|about the author|interview\w*|conversation)\b')

# review: 'Pictures by X', 'A Note by X', 'Preview: Y by X' - short lines that begin with such a word; '"The Map" by X' and 'The Colour of Regret by X' are stories
RE_HELP2 = re.compile(r"(?i)^\W*(?:(?:with|and|the|an?|all|mit|und|bonus|interior|character|author'?s) )*(?:pictures?|photo\w*|drawings?|paintings?|zeichnung\w*|bilder|grafik\w*|letter(?:ing|er|ed)|colou?r(?:s|ing|ed|ist)|inks|pencils|layout|adapt\w*|abridg\w*|annotat\w*|comment\w*|notes?|anmerkung\w*|message|appendix|anhang|dedicat\w*|acknowledg\w*|excerpt|extract|sample|preview|leseprobe|epilogue|epilog|prolog|postscript|titles|karten?|herausgegeben|hrsg|herausgeber|übertrag\w*|gestalt\w*|essay|letter from|bonus)\b")
RE_QUOTED = re.compile(r"""^\W*?(?:\d+\W+)?["“„»«‘'][^"“”„»«]+["”“«»’']\W*$""")


def helps(what):
    """The part in front of 'by' names help with the book, not a piece of it."""
    w = str(what or '').strip(); return not RE_QUOTED.match(w) and bool(RE_HELP.search(w) or RE_HELP2.match(w))


def named(chapters, names, key):
    """The names a chapter list names as writers of its pieces. 'Title: Name' only in a list with several such lines: one alone may be a person of the story."""
    want = {key(n): n for n in names if key(n)}; out, colon = [], {}
    for c in chapters or []:
        t = str((c.get('title') if isinstance(c, dict) else c) or '').strip()
        if not (m := RE_BY.match(t)) or helps(m['what']): continue
        who = [w for w in re.split(r'\s*(?:,|&|\band\b|\bund\b)\s*', re.sub(r'(?i)^(?:by|von)\s+', '', m['who'])) if w]
        hit = [want[key(w)] for w in who if key(w) in want]
        if m['sep']: colon.setdefault(key(who[0]) if who else '', []).extend(hit)
        else: out += hit
    if len(colon) >= 5: out += [n for v in colon.values() for n in v]
    return list(dict.fromkeys(out))


class Proofs:
    def __init__(self, A): self.A, self.by = A, None

    def _full(self, t): return re.sub(r'\W+', ' ', re.sub(r'\([^()]*\)', ' ', str(t or ''))).strip().lower()

    def _audio(self, E):
        """{whole title: [(library, item)]} of the audiobooks"""
        if self.by is None:
            self.by = {}
            for l in self.A.LIBRARY_IDS:
                for i in E.items(l):
                    if not i.get('isMissing') and (t := self._full(((i.get('media') or {}).get('metadata') or {}).get('title'))): self.by.setdefault(t, []).append((l, i))
        return self.by

    def names(self, r, doubt):
        """Those of `doubt` (names of the book r, a record of the series & author task) that wrote this very book."""
        try:
            import ebook_meta as E
            from abs_series import author_key, mid_key1370
            A = self.A; E.A = getattr(E, 'A', None) or A; draws = {n for v in A.SIDE_CREDIT868.values() for n in v or ()}; all_, doubt = doubt, [d for d in doubt if A.name_key(d) not in draws]
            if not doubt: return []
            k = f"{r['lib']}_{r['id']}"; key = lambda n: mid_key1370(author_key(n)); out = set()
            def take(ns): out.update(key(n) for n in ns if n)
            take((A.CO_AUTHORS889.get(k) or {}).get('a') or ())
            j = A.journal_last(k, 'authors') or {}
            if j.get('source') in ('anthology1351', 'co_author889'): take((x.get('name') if isinstance(x, dict) else x) for x in j.get('new') or [])
            audio = r['lib'] in A.LIBRARY_IDS; same = []
            if not audio:
                mine = {key(a) for a in r['authors'] if a not in all_}
                same = [(l, i) for l, i in self._audio(E).get(self._full(r['title']), []) if {key(a) for a in E.author_list732(i['media']['metadata'].get('authorName'))} & mine]
                ln = lambda m, t: A.is_light_novel(m.get('genres') or [], titles=(t,)); light = ln(r, r['title'])
                for _, i in same:
                    if not light and not ln(m_ := i['media']['metadata'], m_.get('title')): take(E.author_list732(m_.get('authorName')))
            left = [d for d in doubt if key(d) not in out]
            for i in ([r['id']] if audio else [i['id'] for _, i in same]) if left else []: take(named((E.full(i).get('media') or {}).get('chapters'), left, key))
            return [d for d in doubt if key(d) in out]
        except Exception as e:  # no answer is no proof against him: nothing is taken off in this run
            logging.warning(f"   🎨 '{r.get('title')}': whether {', '.join(doubt)} wrote it is not known now ({type(e).__name__}: {e}) - they stay"); return list(doubt)
