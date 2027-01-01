"""F1180 - F1183 (user 2026-12-23: the tool has to work alone, nobody looks at the covers any more): what stands on a cover.

Six readers looked at all 10,000 covers. The rules before measured format, sharpness and pages of text; they could not see the cover of another volume ('Half a King' showed
'Half the World'), a foreign edition, a stage play, 'Read by ...' on an e-book, 'Uncorrected Proof', the mark of a pirate site.
 - F1180: the lettering is read by two small networks on this machine (no online service) and judged. A verdict needs positive evidence; what cannot be read says nothing.
 - F1181: a picture that is offered for a book goes through the same judgement before it is taken (gate).
 - F1182: 'cover_refused.json' = fingerprints of pictures somebody or something found bad. They are replaced and never taken again. DATA_DIR may hold a second one with more.
 - F1183: the mark of the pirate site is found by its shape.
What is found goes on ebook_cover_check.json (F763): that search, its waits (F954) and its backup / undo do the rest. Without onnxruntime or numpy the lettering is not read (one line
in the log), the refused list still works. Each picture is read once: cover_text.json keeps the lettering by the picture's fingerprint."""
import contextlib, hashlib, io, json, logging, os, re, struct, sys, threading, time

_ENGINE = {'state': None, 'det': None, 'rec': None, 'chars': None}
_LOCK = threading.Lock()
SIDE, REC_H = 640, 48


def engine():
    """The two small networks (detection, recognition) of PP-OCRv4, from the package rapidocr-onnxruntime (only its model files are used: its code needs OpenCV). -> True when they run."""
    with _LOCK:
        if _ENGINE['state'] is None:
            try:
                import importlib.util
                import numpy, onnxruntime as ort  # noqa: F401
                d = os.path.join(os.path.dirname(importlib.util.find_spec('rapidocr_onnxruntime').origin), 'models')
                o = ort.SessionOptions(); o.intra_op_num_threads = int(os.getenv('COVER_TEXT_THREADS') or min(4, os.cpu_count() or 1)); o.inter_op_num_threads = 1; o.log_severity_level = 3
                det, rec = (ort.InferenceSession(os.path.join(d, n), o, providers=['CPUExecutionProvider']) for n in ('ch_PP-OCRv4_det_infer.onnx', 'ch_PP-OCRv4_rec_infer.onnx'))
                _ENGINE.update(det=det, rec=rec, chars=['', *rec.get_modelmeta().custom_metadata_map['character'].splitlines(), ' '], state=True)
            except Exception as e: _ENGINE.update(state=False, why=f'{type(e).__name__}: {e}')
    return _ENGINE['state']


# The networks run in a process of their own (review 2026-12-23): an illegal instruction, a crash of the library or no memory ends that process, never the run. It ends itself
# after IDLE seconds without a question, so the web UI's process keeps nothing. A picture that ends it twice is kept as 'not readable' for 30 days; after three of them the run stops reading.
IDLE, WAIT = 60, 60
_READER = {'proc': None, 'inside': False, 'off': None, 'bad': 0}
_ASK = threading.RLock()


def _recv(fd, n, until):
    import select
    out = b''
    while len(out) < n:
        if not select.select([fd], [], [], max(0, until - time.monotonic()))[0]: raise TimeoutError(f'no answer in {WAIT} s')
        d = os.read(fd, min(n - len(out), 1 << 20))
        if not d: raise EOFError('the reader ended')
        out += d
    return out


def _answer(p): fd = p.stdout.fileno(); t = time.monotonic() + WAIT; return json.loads(_recv(fd, struct.unpack('>I', _recv(fd, 4, t))[0], t))


def stop():
    p, _READER['proc'] = _READER['proc'], None
    if p:
        with contextlib.suppress(OSError): p.kill()
        with contextlib.suppress(Exception): p.wait(10)
        for f in (p.stdin, p.stdout):
            with contextlib.suppress(OSError): f.close()


STARTS, PAUSE = 3, 300  # F2364


def able(once=False):
    """Can covers be read here? Starts the reader when it is not there. Without the packages nothing is started. F2364 (the gate of 2026-12-26: under high load one start failed, and no cover was read in the whole run): a failed start is tried
    once more at once, then again after PAUSE seconds; after STARTS failures in a row this process stops asking.
    once (F3545): one try that does not count: what comes later in the run still has all of its own."""
    if _READER['inside']: return engine()
    with _ASK:
        if _READER['off']: return False
        if _READER['proc'] and _READER['proc'].poll() is None: return True
        stop()
        if time.monotonic() < _READER.get('next', 0): return False
        import importlib.util
        if gone := [m for m in ('numpy', 'onnxruntime', 'rapidocr_onnxruntime') if importlib.util.find_spec(m) is None]: _READER['off'] = f"not installed: {', '.join(gone)}"; return False
        if once:
            if why := _start(): stop(); logging.info(f"   🖼️ The reader of the covers did not start ({why}): the titles are judged without it")
            return not why
        for again in (True, False):
            if not (why := _start()): _READER.update(fails=0, next=0, why=None); return True
            stop(); n = _READER['fails'] = _READER.get('fails', 0) + 1; _READER['why'] = why; logging.info(f"   🖼️ The reader of the covers did not start ({why}), time no. {n}")
            if n >= STARTS: _READER['off'] = why; return False
            if not again: _READER['next'] = time.monotonic() + PAUSE
        return False


def _start():
    """-> '' or why the reader's process does not run."""
    import subprocess
    try:
        n = os.getenv('COVER_TEXT_THREADS') or str(min(4, os.cpu_count() or 1))
        p = _READER['proc'] = subprocess.Popen([sys.executable, '-I', '-B', os.path.abspath(__file__), '--reader'], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                               env={**os.environ, 'COVER_TEXT_THREADS': n, 'OPENBLAS_NUM_THREADS': '1', 'OMP_NUM_THREADS': n})
        h = _answer(p); return '' if h.get('ok') else str(h.get('why') or 'no reason given')
    except Exception as e: p = _READER['proc']; code = p.poll() if p else None; return f"{type(e).__name__}: {e}{f' (ended with {code})' if code is not None else ''}"


def shut():
    """F2364: the reader is here, but does not run now (another process may read the covers): what was not read is no answer. False where the packages are missing: it will never be read there."""
    return not _READER['inside'] and bool(_READER['off'] or time.monotonic() < _READER.get('next', 0)) and not str(_READER['off'] or '').startswith('not installed')


def examine(data, im=None, shapes=False):
    """{'x': lettering, 'm': 1 pirate mark, 'p': 1 drawn by a program, 'g' and 'k' / 'b' / 'w' / 'r': shapes1690} of a picture, or None: it cannot be read here. shapes: only the latter (its lettering is kept)."""
    if _READER['inside']: return (shapes1690 if shapes else _examine)(im or E._img750(data)) if engine() else None
    with _ASK:
        for _ in (1, 2):
            if not able(): _READER['mute'] = _READER.get('mute', 0) + shut(); return None
            p = _READER['proc']
            try: p.stdin.write(struct.pack('>I', len(data) | (1 << 31 if shapes else 0)) + data); p.stdin.flush(); return _answer(p)
            except (OSError, EOFError, TimeoutError, ValueError) as e: why = f'{type(e).__name__}: {e}'; stop()
        _READER['bad'] += 1; logging.warning(f"   🖼️ A cover ended the reader twice ({why}): taken as not readable")
        if _READER['bad'] >= 3: _READER['off'] = 'it ended with three covers'
        return {'g': SHAPES} if shapes else {'x': [], 'c': 1}


def _examine(im):
    r = {'x': []}
    try: r['x'] = read(im)
    except Exception as e: logging.warning(f"   🖼️ The lettering of a cover could not be read ({type(e).__name__}: {e})"); r['c'] = 1
    try:
        if mark(im) >= 0.8: r['m'] = 1
        if drawn(im): r['p'] = 1
    except Exception as e: logging.warning(f"   🖼️ The shapes of a cover could not be looked at ({type(e).__name__}: {e})")
    return {**r, **shapes1690(im)}


def serve():
    """The reader's own process: picture in, JSON out. Ends when nobody asks any more."""
    import select
    out = os.dup(1); os.dup2(2, 1)  # nothing else may write between the answers
    def say(d):
        b = json.dumps(d).encode(); b = struct.pack('>I', len(b)) + b
        while b: b = b[os.write(out, b):]
    with contextlib.suppress(OSError): os.nice(5)
    with contextlib.suppress(OSError), open('/proc/self/oom_score_adj', 'w') as f: f.write('1000')  # no memory left: this one goes, not the run
    if not engine(): say({'why': _ENGINE.get('why')}); return
    from PIL import Image, ImageDraw
    try: im = Image.new('RGB', (320, 480), 'white'); ImageDraw.Draw(im).rectangle((40, 200, 280, 240), fill='black'); read(im)  # both networks once: a machine that cannot run them says so here
    except Exception as e: say({'why': f'{type(e).__name__}: {e}'}); return
    say({'ok': 1})
    while select.select([0], [], [], IDLE)[0]:
        try: n = struct.unpack('>I', _recv(0, 4, time.monotonic() + WAIT))[0]; only, n = n >> 31, n & (1 << 31) - 1; data = _recv(0, n, time.monotonic() + WAIT)
        except (EOFError, TimeoutError): return
        try: im = Image.open(io.BytesIO(data)).convert('RGB')
        except Exception: say({'g': SHAPES} if only else {'x': []}); continue
        say(shapes1690(im) if only else _examine(im))


def _blobs(mask):
    """Connected areas (8 neighbours) of a bool map -> [(ys, xs)] as numpy arrays. Runs of a row joined with the runs of the row above."""
    import numpy as np
    H, W = mask.shape; m = np.zeros((H, W + 2), bool); m[:, 1:-1] = mask
    d = m[:, 1:] != m[:, :-1]; ys, xs = np.nonzero(d); y, a, b = ys[::2], xs[::2], xs[1::2]  # run: a .. b-1
    n = len(y); par = list(range(n))
    def root(i):
        while par[i] != i: par[i] = par[par[i]]; i = par[i]
        return i
    first = np.searchsorted(y, np.arange(H + 1)); al, bl = a.tolist(), b.tolist()
    for r in range(1, H):
        i, j, ie, je = first[r - 1], first[r], first[r], first[r + 1]
        while i < ie and j < je:
            if al[i] <= bl[j] and al[j] <= bl[i]: x, z = root(i), root(j); par[max(x, z)] = min(x, z)
            if bl[i] < bl[j]: i += 1
            else: j += 1
    out = {}
    for i in range(n): out.setdefault(root(i), []).append(i)
    return [(np.concatenate([np.full(bl[i] - al[i], y[i]) for i in g]), np.concatenate([np.arange(al[i], bl[i]) for i in g])) for g in out.values()]


def read(im):
    """The lettering of a picture -> [[text, sureness 0 - 100, x, y, height]] from top to bottom (x, y: the middle, all as parts of 1000 of the picture)."""
    import math
    import numpy as np
    im = im.convert('RGB'); w0, h0 = im.size; s = SIDE / max(w0, h0)
    w, h = (max(32, round(v * s / 32) * 32) for v in (w0, h0))
    x = (np.asarray(im.resize((w, h), 2), np.float32)[:, :, ::-1] / 127.5 - 1).transpose(2, 0, 1)[None]
    p = _ENGINE['det'].run(None, {_ENGINE['det'].get_inputs()[0].name: x})[0][0, 0]
    crops, fx, fy = [], w0 / w, h0 / h
    big = im if max(w0, h0) <= 1600 else im.resize((round(w0 * 1600 / max(w0, h0)), round(h0 * 1600 / max(w0, h0))), 2); q = big.width / w0
    for ys, xs in _blobs(p > 0.3):
        if len(ys) < 12 or p[ys, xs].mean() < 0.5: continue
        X, Y = (xs + 0.5) * fx * q, (ys + 0.5) * fy * q; cx, cy = X.mean(), Y.mean()  # in pixels of 'big'
        c = np.cov(np.stack([X, Y])) if len(X) > 2 else np.eye(2); ang = 0.5 * math.atan2(2 * c[0, 1], c[0, 0] - c[1, 1]); ev = np.linalg.eigvalsh(c)
        ang = ang if ev[1] > 4 * max(ev[0], 1e-6) else 0.0
        up = abs(ang) > math.pi / 4  # standing lettering
        if up: ang -= math.copysign(math.pi / 2, ang)
        if abs(ang) < 0.05 or abs(ang) > 0.8: ang = 0.0
        ca, sa = math.cos(ang), math.sin(ang); u, v = (X - cx) * ca + (Y - cy) * sa, -(X - cx) * sa + (Y - cy) * ca
        half = 0.5 * fx * q; u0, u1, v0, v1 = u.min() - half, u.max() + half, v.min() - half, v.max() + half
        grow = 0.8 * (u1 - u0) * (v1 - v0) / (u1 - u0 + v1 - v0); u0 -= grow; u1 += grow; v0 -= grow; v1 += grow
        if min(u1 - u0, v1 - v0) < 6: continue
        size = (max(1, round(u1 - u0)), max(1, round(v1 - v0))); pt = lambda a, b: (cx + a * ca - b * sa, cy + a * sa + b * ca)
        if ang: t = big.transform(size, 3, (*pt(u0, v0), *pt(u0, v1), *pt(u1, v1), *pt(u1, v0)), 2)  # 3 = QUAD, 2 = bilinear
        else: t = big.crop((round(cx + u0), round(cy + v0), round(cx + u0) + size[0], round(cy + v0) + size[1]))
        if t.height >= 1.5 * t.width: t = t.transpose(2)  # by 90 degrees
        m = pt((u0 + u1) / 2, (v0 + v1) / 2); crops.append((t.width / t.height, t, round(1000 * m[0] / big.width), round(1000 * m[1] / big.height), round(1000 * min(size) / big.height)))
    crops.sort(key=lambda c: c[0]); out = []
    for a in range(0, len(crops), 6):
        part = crops[a:a + 6]; W = min(3200, math.ceil(REC_H * max(320 / 48, part[-1][0]))); x = np.zeros((len(part), 3, REC_H, W), np.float32)
        for i, (r, t, *_) in enumerate(part):
            ww = min(W, math.ceil(REC_H * r)); x[i, :, :, :ww] = (np.asarray(t.resize((ww, REC_H), 2), np.float32)[:, :, ::-1] / 127.5 - 1).transpose(2, 0, 1)
        y = _ENGINE['rec'].run(None, {_ENGINE['rec'].get_inputs()[0].name: x})[0]; k, v = y.argmax(2), y.max(2)
        for i, (_, _, mx, my, mh) in enumerate(part):
            keep = [j for j in range(k.shape[1]) if k[i, j] and (j == 0 or k[i, j] != k[i, j - 1])]
            if keep: out.append([''.join(_ENGINE['chars'][k[i, j]] for j in keep).strip(), int(100 * v[i, keep].mean()), mx, my, mh])
    return sorted((o for o in out if o[0]), key=lambda o: (o[3], o[2]))


# F1183: the mark a pirate site stamps on its covers (24 e-books of 5,200 on 2026-12-23), as a shape of 65 x 43 points in a picture 600 wide.
MARK = (43, 65, 'c-k$Hv26n}3`M`7LM2Dw8mW#REI3^z$Vg%5(j!>F4G_6wA&8+a79_qx1o=qnh?9-yB00MT*&l8ff5#pacB2E>vX9(?$tNOVL!J1HJjhRkxct<j;DaA6chEtnB?Bq7fjwB7Ku}s~q^zZvmMvZoGg~%l;IEMeDROsA4xL?&DbbytT5H%O?{zF)F<F)<?$;RUP1HB#e*J^bm45@hV$9nIiaF3X<WUb8X_}(25O!{%yTiZ31+0FbrLX$uDjoG-R|^RPZ>zD%Vv6<rFV3<b%cQTh;17X-ia-')
_MARK = {}


def mark(im):
    """How sure the pirate mark stands on the cover, 0 - 1: somewhere in the picture its shape has ONE colour and its outline another (any colour, any place)."""
    import base64, zlib
    import numpy as np
    w, h = im.size
    if not 1.3 < h / max(w, 1) < 1.8: return 0.0
    H = round(600 * h / w); g = np.asarray(im.convert('L').resize((600, H), 2), np.float64); shape = (H, 600)
    if shape not in _MARK:
        a, b, t = MARK; m = np.unpackbits(np.frombuffer(zlib.decompress(base64.b85decode(t)), np.uint8))[:a * b].reshape(a, b).astype(bool); m = np.pad(m, 4)
        def wide(x):
            y = x.copy()
            for dy in (-1, 0, 1):
                for dx in (-1, 0, 1): y |= np.roll(np.roll(x, dy, 0), dx, 1)
            return y
        inner = ~wide(~m); w1 = wide(m); ring = wide(wide(w1)) & ~w1
        _MARK.clear(); _MARK[shape] = [(np.conj(np.fft.rfft2(x.astype(float), shape)), x.sum(), None, x) for x in (inner, ring)]
    F1, F2 = np.fft.rfft2(g), np.fft.rfft2(g * g); stat = []
    for M, n, *_ in _MARK[shape]: stat.append([np.fft.irfft2(F * M, shape)[:H - 51, :600 - 73] / n for F in (F1, F2)])
    (a1, a2), (r1, r2) = stat
    inside = np.maximum(a2 - a1 * a1, 0); out = r2 - 2 * a1 * r1 + a1 * a1  # scatter within the shape; mean squared distance of the outline from the shape's colour
    score = out / (out + 12 * inside + 150); best = 0.0; (_, mi), (_, mr) = _MARK[shape][0][2:], _MARK[shape][1][2:]
    for _ in range(200):  # the best places: now point by point - the shape is even, its outline differs nearly everywhere
        y, x = np.unravel_index(int(score.argmax()), score.shape)
        if score[y, x] < 0.85: break
        d = np.abs(g[y:y + 51, x:x + 73] - a1[y, x]); best = max(best, min(float((d[mi] < 24).mean()), float((d[mr] > 16).mean())))
        score[max(0, y - 6):y + 7, max(0, x - 6):x + 7] = 0
    return best


def drawn(im):
    """F1180: calibre's own covers in any of its colours (4 : 3, a plain or shaded ground, lettering, at most a frame): flat rows, or one ink on one ground, the frame the same on both sides and nothing between title and author."""
    import numpy as np
    w, h = im.size
    if not 1.325 < h / max(w, 1) < 1.342: return False
    if E.calibre_blocks3130(im): return True  # F3130
    a = np.asarray(im.convert('RGB').resize((90, 120), 4), np.int16); d = np.abs(a - np.median(a, 1, keepdims=True)).max(2)
    ground = np.median(a, 1); bands = np.abs(np.diff(ground, axis=0)).max()  # a publisher's cover made of bands ('A Short History of Nearly Everything') changes its ground at once
    if (d <= 6).mean() >= 0.8 and bands <= 24: return True
    ring = np.ones((120, 90), bool); ring[14:106, 12:78] = False; m = np.abs(a - a[:, ::-1]).max(2)
    void = a[72:92, 18:72]; step = max(np.abs(np.diff(void, axis=0)).max(), np.abs(np.diff(void, axis=1)).max())
    return bool(np.percentile(m[ring], 90) <= 40 and np.median(m[ring]) <= 8 and step <= 6 and np.median(a) > 40)


# ---- F1690, F1694, F1695: what the shape of a picture tells. Looked at once per picture ('g' = SHAPES in cover_text.json), also when its lettering is kept from before
SHAPES = 3  # 3: F2366 - F2368. 2: F1930. raise it with a new or changed shape: every kept picture is looked at once more (its lettering is not read again)
# F1690 (2026-12-25, 'Third Girl', 'Ahsoka', 'Something Rotten'): Amazon's 'look inside' prints 'Copyrighted Material' (German: 'Urheberrechtlich geschütztes Material') in small type in the middle of the upper and lower edge, always
# in the same letters and at the same width: 1/5 of the picture's. (left edge from, to; sureness; rows, columns; the letters in steps of 1/7) in a picture 333 wide
IMPRINT = ((133, 137, 0.33, 11, 66, 'c-oax(Qbq=46~EM{{M3aG(HEW=`?mHUCKk#*p5jHfW({7xs3X!_MZ7k@H0)l6yP1oJ41KgGE${Fzut)S77I&>J}Qk+tf6&u5^-S>FgS)Kk7Hi_$YW+gvIxU128)<tVAn`4VIGqOO5yp+7;c!~n^@t_CNbi$x=G<;P9i(g)_}x;47%<Hby&t3HfgtoGQ)~tyH?0D#O~5O%}aqXOmvG@Q2E@L*6I@4r`>7Vb}Jw(?h&-l=s)i+=Lj3saG~rE?R3}AgqI;MtDQM={R&+H{oOnzCsWUN^Lsxp--Ygv0T0i3xds'),
           (93, 98, 0.45, 11, 144, 'c-l>ri-PMQ2t)-;_y51Q3ik}OyVo?SF**#x!>m@7+2W6<=5C7#3!3rd*1ASAch^F%m$AklYdox>cv-0pI?b>KNWtrzEcGxCW6N0ku39ycejtpYieTGt6TA%@?&RX<pVJE~K**kU+pLK%ub6WkY-+>PzJLt(y}ga#g<vgPmv$x-XzYZI<3g(chhEv_GMQzKH2VfbzP1boGv9%g*z>VZ3@Z>cAJ!HjUMOy&Sal_=2fjU3+u##VbIaNrdYa^C0C?}M*g!sOJrP2-$J-2dFl#Si;6F%?bD(;0iii-em6t0QKKP@U_<qJs@eEn67qZ=V`90Ce;+}^9>QJ(bgh-E@8S7l>8kUBLT$yN%hneT1J@$oSSIdZnmMQ%TOSY932J$*56``n<HECganbmsZ%H1Nz>|Rgr0P3K3fU85|7q+s2m4mAl87DnAKnI#$=diZd7CF1ekt?vK+)1l;!%!9u7!-tWg*`TyfMY?H?Kt8G6eI-5l0Zf|xdbOZXyES(*t(+mK759FUQ6)vePc;DAoqH4>@2|$?o@Kfw>-#(n6?-B0kyjn2T4d-5fqe4f~w4^s7J)!xIj`z!3P8-IB-jOMrIs#hz9{t8KvL(OQm9XkXIS;bdms{sxFr=PT|T7^r4_0ffyG)39+@%htR3I)3gID&$v@qzeSYurnpWnEAzFID#5OIc3gc?UfJ$?-OmfOZdxP-(|E;N(|fw9tnONpWm?jwVB7YZ#-uL5N8dK($QPULGu`HoP<3&A3Js5X^=5UC85A<K>50$Yv7fE<u^#G0>)RdeOXt(T<bC(un!Qv;TbBea>GTHGvi%mjy2iKoaq8*`pLW)!?JQNnG@|F(KQHmI?!KSKI`l@gHT~w(ocI<I-Ntp``3DJ;q8b'))
_IMPRINT = []


def imprint1690(im):
    """'Copyrighted Material' at the upper or lower edge: correlation with those very letters, each row's own mean taken off (a line or a row of large type says nothing). 10,218 covers: 30 have it, all looked at, no other one hit (sureness 0.34 - 0.86, the next one 0.31; a picture wider than 700 has to show more: the widest real one has 600);
    the reader itself finds 14 (type of 5 points in a picture 300 wide)."""
    import base64, zlib
    import numpy as np
    w, h = im.size
    if not 1.15 < h / max(w, 1) < 2.2: return False
    if not _IMPRINT:
        for x0, x1, lim, a, b, t in IMPRINT: v = np.frombuffer(zlib.decompress(base64.b85decode(t)), np.int8).reshape(a, b).astype(float); v -= v.mean(1, keepdims=True); _IMPRINT.append((x0, x1, lim, v / np.sqrt((v * v).sum())))
    W = max(1, round(500 * w / h)); g = im.convert('L').resize((W, 500), 2)
    for y in (0, 470):
        a = np.asarray(g.crop((0, y, W, y + 30)).resize((333, 30), 2), float)
        for x0, x1, lim, v in _IMPRINT:
            p = np.lib.stride_tricks.sliding_window_view(a[:, x0:x1 + v.shape[1]], v.shape); d = p - p.mean(3, keepdims=True)
            if np.abs((d * v).sum((2, 3)) / np.maximum(np.sqrt((d * d).sum((2, 3))), 35)).max() >= max(lim, 0.45 * (w > 700)): return True
    return False


def _hull(p):
    """Area of the smallest outline without a dent round the points."""
    def half(q):
        o = []
        for a in q:
            while len(o) > 1 and (o[-1][0] - o[-2][0]) * (a[1] - o[-2][1]) - (o[-1][1] - o[-2][1]) * (a[0] - o[-2][0]) <= 0: o.pop()
            o.append(a)
        return o[:-1]
    p = sorted(set(p)); h = half(p) + half(p[::-1]); return abs(sum(a[0] * b[1] - b[0] * a[1] for a, b in zip(h, h[1:] + h[:1]))) / 2


def box1694(im):
    """F1694 ('Empire in Black and Gold', 'The Infinite Extent', 'Blessed Time: The Complete Series'): the picture of a printed book or a box standing at an angle on a plain grey, white or black ground: ONE shape without a dent, nothing
    beside it, and clearly no upright rectangle. A designed cover on a plain ground has its lettering there; a torn-paper design ('Neverwhere', 'Hannibal Rising') fills its rectangle. 5,337 portrait covers: these three, the next one 0.96."""
    import numpy as np
    w, h = im.size
    if not 1.15 < h / max(w, 1) < 2.2: return False
    a = np.asarray(im.convert('RGB').resize((200, 300), 4), np.int16); H, W = 300, 200
    bg = np.median(np.concatenate([a[0], a[-1], a[:, 0], a[:, -1]]), 0)
    if bg.max() - bg.min() > 12: return False
    ground = np.zeros((H, W), bool)
    for ys, xs in _blobs(np.abs(a - bg).max(2) <= 26):
        if ys.min() == 0 or ys.max() == H - 1 or xs.min() == 0 or xs.max() == W - 1: ground[ys, xs] = True
    if not 0.1 <= ground.mean() <= 0.6: return False
    B = sorted(_blobs(~ground), key=lambda b: -len(b[0])); ys, xs = B[0]
    if sum(len(b[0]) for b in B[1:] if len(b[0]) > 12) > 0.004 * H * W: return False
    p = [(int(f), y + k) for y in range(ys.min(), ys.max() + 1) for q in (xs[ys == y],) if len(q) for f in (q.min(), q.max() + 1) for k in (0, 1)]
    hull = _hull(p); return bool(len(ys) >= 0.965 * hull and hull <= 0.94 * (ys.max() - ys.min() + 1) * (xs.max() - xs.min() + 1))


def page2290(im):
    """F2290 ('Do No Harm': the title page, 'The Third Chimpanzee': the copyright page): a white page with nothing but a little dark print on it, a coloured edge aside. 10,750 covers: these two; the whitest real portrait cover
    ('Unterleuten') has 0.87 white with a bird on it, the whitest square ones ('Bonk', 'Behave') 0.91 / 0.89."""
    w, h = im.size
    if not 1.15 < h / max(w, 1) < 2.2: return False
    p = list(im.convert('RGB').resize((120, 180), 4).crop((12, 12, 108, 168)).getdata()); n = len(p); colour = sum(max(q) - min(q) >= 60 for q in p) / n
    white = sum(min(q) >= 232 and max(q) - min(q) <= 14 for q in p) / n; ink = [k for k in range(156) if any(max(q) <= 200 for q in p[k * 96:k * 96 + 96])]
    return colour <= 0.008 and (white >= 0.93 or white >= 0.87 and bool(ink) and ink[-1] < 80)  # the print ends in the upper half: a page, no design


def frame1695(im):
    """F1695 and F2291 ('Die Gefährten': a cover on light paper, 248, in a frame of pure white, 255; the only one of 5,600 e-books): with the strictest white, too."""
    return _frame1695(im, 228) or _frame1695(im, 252)


def _frame1695(im, least):
    """F1695 ('Lord Hornblower', 'The Treason of Isengard', 'UR'): a cover pasted on white -> (left, top, right, bottom) of the cover, else None. White to 98.5 % outside of it; right behind, all along each edge, and a little deeper no white: a
    design with a white margin has white behind its frame, too ('Who Ate the First Oyster?', the Diogenes covers). Or white at both sides alone, equally wide, on a picture too wide for a book that has a book's shape without them
    ('Die Akte Vaterland': the white corner of its label touches the edge). What is left must have a book's shape."""
    w, h = im.size
    if not 1.15 < h / max(w, 1) < 2.2: return None
    W, H = 300, round(300 * h / w); p = im.convert('RGB').resize((W, H), 4).load(); white = lambda x, y: min(p[x, y]) >= least and max(p[x, y]) - min(p[x, y]) <= 12
    if not all(white(x, y) for x in (0, W - 1) for y in (0, H - 1)): return None
    col = lambda x, a=0, b=H: sum(white(x, y) for y in range(a, b)) / (b - a); row = lambda y, a=0, b=W: sum(white(x, y) for x in range(a, b)) / (b - a)
    l, r = (next((i for i in range(W // 4) if col(k(i)) < 0.985), None) for k in (lambda i: i, lambda i: W - 1 - i)); t, b = (next((i for i in range(H // 5) if row(k(i)) < 0.985), None) for k in (lambda i: i, lambda i: H - 1 - i))
    if None in (l, r, t, b) or max(l, r, t, b) < 2: return None
    edge = [max(col(x, t, H - b) for x in v) for v in ((l + 1, l + 6), (W - 2 - r, W - 7 - r))] + [max(row(y, l, W - r) for y in v) for v in ((t + 1, t + 6), (H - 2 - b, H - 7 - b))]
    q = 1 / 300 * w; m = lambda i: round((i + 1) * q) if i else 0; box = m(l), m(t), w - m(r), h - m(b); shape = (box[3] - box[1]) / (box[2] - box[0])
    sides = not t and not b and min(l, r) >= 18 and abs(l - r) <= 2 and h / w < 1.4 and 1.45 <= shape <= 1.7 and max(edge[:2]) <= 0.2
    return box if 1.38 <= shape <= 1.75 and (max(edge) <= 0.05 or sides) else None


def slant1930(im):
    """F1930 ('Ilse Witch' came as the scan of a worn library copy, 2026-12-25): at one side of a portrait cover the ground of the scanner or the block of pages shows, and its border is a straight line that does NOT run along the edge of the
    picture: 3 px and more of 500 from one end to the other. A drawn frame runs with the edge, a torn or painted one is not straight ('The Hallmarked Man', 'Dumb Witness': they stray 1 px and more from any line, these 0.8 at most), a worn
    scan cut along its edge looks like any cover. 5,076 e-book covers: 5 hits, all real ('The Drawing of the Three', "The Serpent's Tale", 'Moreta', 'The Fall', 'Clear and Present Danger'), the next one 2.9. Of the 34 photos and scans of printed copies known that day it finds 5: the others only F1182 knows (brightness, colour, a library's bar code tell nothing sure)."""
    w, h = im.size
    if not 1.15 < h / max(w, 1) < 2.2: return False
    at = {'l': lambda p, W, H, i, d: p[d, i], 'r': lambda p, W, H, i, d: p[W - 1 - d, i], 't': lambda p, W, H, i, d: p[i, d], 'b': lambda p, W, H, i, d: p[i, H - 1 - d]}; sides = 'lrtb'; im = im.convert('RGB'); med = lambda v: sorted(v)[len(v) // 2]
    for H in (500, 600, 700):  # review: whole pixels are counted, one size alone is a throw of the dice: the painted frame of 'The Dutch House' had 1.7 to 3.2 and was a scan in 20 of 56 sizes. The same side has to say it in all three
        W, D, found = round(w * H / h), round(16 * H / 500), ''; p = im.resize((W, H), 4).load()
        for side in sides:
            n = H if side in 'lr' else W; q = lambda i, d: at[side](p, W, H, i, d); bg = tuple(med([q(i, 0)[c] for i in range(n)]) for c in range(3)); off = lambda x: max(abs(a - b) for a, b in zip(x, bg)); at_edge, line = 0, []
            for i in range(n):
                d = next((d for d in range(D) if off(q(i, d)) > 28), D)
                if not d: at_edge += 1
                elif d < D and off(q(i, min(d + 2, D))) >= 45: line.append((i, d))
            if len(line) < 0.7 * n or len(line) + at_edge < 0.85 * n: continue
            m = len(line) // 3; (x0, y0), (x1, y1) = ((med([i for i, _ in v]), med([d for _, d in v])) for v in (line[:m], line[-m:])); k = (y1 - y0) / max(x1 - x0, 1)
            if abs(k * n) >= 3 * H / 500 and sorted(abs(d - y0 - k * (i - x0)) for i, d in line)[int(len(line) * 0.8)] <= 0.8 * H / 500: found += side
        sides = found
        if not sides: return False
    return True


def bars1699(im):
    """F1699 (review): a portrait book cover between two bars on a square picture (Audible does it, too): plain, blurred or mirrored ones without fine detail; a straight step at the same distance on both sides that reaches the upper and
    the lower edge and does not go back behind it (the drawn line of 'Foundryside' does); between them a book's shape. 4,880 square audiobook covers: 67 have it (57 of them noted by the readers, 10 overlooked), all looked at, none wrong. Not seen: bars with a pattern or in the ground's own colour. -> the width of a bar in 300ths of the picture (F1931) or False"""
    try: import numpy as np
    except ImportError: return False  # an image without the reader's packages: as before the rule
    w, h = im.size
    if not 0.9 < h / max(w, 1) < 1.1: return False
    a = np.asarray(im.convert('RGB').resize((300, 300), 4), float); st = np.abs(a[:, 2:] - a[:, :-2]).max(2) > 9
    col = None
    for b in range(36, 63):
        s = [st[:, b - 2:b + 1].max(1), st[:, 297 - b:300 - b].max(1)]
        if min(x.mean() for x in s) < 0.5 or min(q.mean() for x in s for q in (x[:12], x[-12:])) < 0.5: continue
        if col is None:
            hf = np.abs(a[1:-1, 2:] - 2 * a[1:-1, 1:-1] + a[1:-1, :-2]).mean(2) + np.abs(a[2:, 1:-1] - 2 * a[1:-1, 1:-1] + a[:-2, 1:-1]).mean(2); col, mean = np.percentile(hf, 95, axis=0), hf.mean(0)
        out = max(col[2:b - 4].max(), col[301 - b:295].max()); inn = (mean[b + 3:b + 30].mean() + mean[268 - b:295 - b].mean()) / 2
        stays = min((np.abs(np.median(a[:, o:o + 8], 1) - np.median(a[:, i:i + 10], 1)).max(1) > 9).mean() for o, i in ((b - 12, b + 3), (304 - b, 287 - b)))
        if out <= 16 and inn > max(3, out / 3) and stays >= 0.5: return b
    return False


def article2552(x, title):
    """F2552: how a cover (x: its kept lettering) writes the title: 'the' (or another article) right in front of it, '' without any, None = it does not show the title, or an article stands somewhere by itself (which word it belongs to cannot be told).
    ''  is weak: small articles are often not read."""
    x = json.loads(x) if isinstance(x, str) and x else x or []; z = lambda t: re.sub(r'[^a-z0-9]', '', fold(t)); L = [z(r[0]) for r in x if isinstance(r, (list, tuple)) and r]; t = z(title); j = ''.join(L)
    if len(t) < 6 or t not in j: return None
    if h := next((y[:-len(t)] for y in L if y in ('a' + t, 'an' + t)), ''): return h  # review: 'A WIZARD OF EARTHSEA' in one line was read as a title without an article
    m = re.search(r'(the|der|die|das)$', j[:j.find(t)]); return m[1] if m else None if any(y in ('the', 'der', 'die', 'das', 'a', 'an') for y in L) or re.search(r'an?$', j[:j.find(t)]) else ''


def barred1699(iid):
    """The cover this item had when it was last looked at is one with bars (bars1699). Not on the list of bad covers: audio_covers853 looks at it as it does at the other 'side bars' (a cover set by hand stays)."""
    return bool((store()['x'].get((store()['i'].get(iid) or ['', ''])[1]) or {}).get('r'))


def _strip2366(a):
    """a: the picture 600 high, one side turned to the left -> (width of a strip there or 0, how sure: step, reaches both ends, one colour, nothing at its border, another colour behind it)."""
    import numpy as np
    H, W = a.shape[:2]; lo, hi = max(5, round(0.013 * W)), round(0.15 * W); st = np.abs(a[:, 4:hi + 8] - a[:, :hi + 4]).max(2) > 24; best = None
    for d in range(lo, hi):
        s = st[:, d - 2].mean()
        if s < 0.85: continue
        v = np.median(a[:, 1:max(2, d - 2)], 1); p = np.pad(v, ((20, 20), (0, 0)), 'edge'); base = np.median(np.lib.stride_tricks.sliding_window_view(p, 41, 0), -1); plain = (np.abs(a[:, 1:max(2, d - 2)] - base[:, None]).max(2) <= 22).mean()  # its colour, row by row: lettering and a shade are no fault
        if plain >= 0.7 and (best is None or s + plain > best[0]): best = s + plain, d, base, s, plain
    if best is None: return None
    _, d, base, s, plain = best; e = st[:, d - 2]; k = max(6, W // 40); run = over = 0
    for z in np.abs(a[:, d - 4:d - 2] - base[:, None]).max(2).min(1) > 40: run = run + 1 if z else 0; over = max(over, run)  # a letter that runs over the border: 34 rows of 600 at 'Translation State', at most 2 at the 31 real ones
    return {'d': d, 'over': over, 'step': s, 'plain': plain, 'ends': min(e[:15].mean(), e[-15:].mean()), 'one': (np.abs(base - np.median(base, 0)).max(1) <= 30).mean(),
            'edge': (np.abs(a[:, max(1, d - 4):max(2, d - 2)] - base[:, None]).max(2) <= 26).mean(), 'other': (np.abs(np.median(a[:, d + 3:d + 3 + k], 1) - base).max(1) > 28).mean()}


def strip2366(im, listed=False):
    """F2366 (35 covers of the stock, 'James', 'Demon Copperhead', 'The House in the Cerulean Sea': the coloured band of the flap or the spine, mostly with 'A New York Times bestseller', was cut in with the front): at ONE side of a portrait
    cover a strip of 1.3 to 15 % of the width, with a border as straight as a ruler from the upper to the lower edge, another colour behind it everywhere, nothing that crosses or touches the border, lettering in it allowed. No strip: a band at
    both sides (the design of 'Sleeping Giants', a frame), a torn edge ('Harry Potter and the Goblet of Fire'), a drawing or the title over it ('Was man von hier aus sehen kann', 'Translation State'), a border that is only a line ("Rosemary's Baby"). 5,376 e-book covers: 31 have one, all looked at.
    listed: somebody has seen the strip, it only has to be found. -> (left, top, right, bottom) of the front, or None"""
    try: import numpy as np
    except ImportError: return None
    w, h = im.size
    if not 1.15 < h / max(w, 1) < 2.2 or h < 300: return None
    im = im.convert('RGB'); a = np.asarray(im.resize((round(600 * w / h), 600), 4 if h >= 600 else 1), np.int16); got = {k: _strip2366(b) for k, b in (('l', a), ('r', a[:, ::-1]))}
    sure = lambda q: bool(q) and (q['step'] >= 0.85 and q['ends'] >= 0.6 and q['other'] >= 0.85 if listed else q['over'] <= 8 and q['step'] >= 0.98 and q['ends'] >= 0.85 and q['plain'] >= 0.84 and q['edge'] >= 0.93 and q['other'] >= 0.95 and (q['one'] >= 0.9 or q['step'] >= 0.995 and q['edge'] >= 0.94))
    side = [k for k in 'lr' if sure(got[k])]
    if len(side) != 1: return None
    k, o = side[0], got['r' if side[0] == 'l' else 'l']
    if o and not listed and o['step'] >= 0.9 and o['other'] >= 0.9 and o['ends'] >= 0.6 and abs(o['d'] - got[k]['d']) <= 6: return None  # nearly as wide a one at the other side
    b = im if k == 'l' else im.transpose(0); x, r = got[k]['d'] * w / a.shape[1], max(3, round(0.012 * w)); lo = max(0, round(x) - r); g = np.asarray(b.crop((lo, 0, min(w, round(x) + r + 2), h)), np.int16)
    x = lo + int(np.argmax(np.minimum(np.abs(g[:, 2:] - g[:, :-2]).max(2), 60).mean(0))) + 2 + max(1, round(0.002 * w))  # 2: behind the step, and the soft pixels of a picture that was made smaller
    return ((x, 0, w, h) if k == 'l' else (0, 0, w - x, h)) if 1.25 <= h / (w - x) <= 1.8 else None


def pasted2366(im):
    """F2366, only for a picture somebody has seen ('Der Schimmelreiter': the tabs of the design stand out into the white, 'Robots and Empire': an uneven white rim inside a dark line of the scan): white along most of all four edges, frame1695
    asks for more -> (left, top, right, bottom) of the cover or None."""
    w, h = im.size
    if not 1.15 < h / max(w, 1) < 2.2: return None
    W, H = 300, round(300 * h / w); p = im.convert('RGB').resize((W, H), 4).load(); white = lambda x, y: min(p[x, y]) >= 228 and max(p[x, y]) - min(p[x, y]) <= 14; box = []
    for f, n in ((lambda x: sum(white(x, y) for y in range(H)) / H, W), (lambda y: sum(white(x, y) for x in range(W)) / W, H)):
        for g in (lambda i: i, lambda i: n - 1 - i):
            a = next((i for i in range(3) if f(g(i)) >= 0.72), None); b = None if a is None else next((i for i in range(a, n // 5) if f(g(i)) < 0.72), None)
            if b is None: return None
            box.append(round((b + 1) * w / 300))
    l, r, t, b = box; return (l, t, w - r, h - b) if 1.3 <= (h - t - b) / (w - l - r) <= 1.8 else None


def line2367(im):
    """F2367 ('Gateway', 'Nova Terra: Greymane', 'Tongue Eater': a light grey line all round, 'Game Theory' at two sides): a thin light line (up to 1.5 % of the width) at an edge, the same over its whole length, behind it the picture. Cut
    off; at most 1.5 % of the picture goes. At least one side has 0.4 % of the width (a single light row of pixels of 2,500 is not worth a new file). A light ground that fades out, a broader white or a pattern whose light comes back ("Time's Second Arrow") is none. -> (left, top, right, bottom) or None"""
    try: import numpy as np
    except ImportError: return None
    w, h = im.size
    if not 1.15 < h / max(w, 1) < 2.2 or w < 200: return None
    im = im.convert('RGB'); m = max(3, round(0.015 * w)); k = 3 * m + 4; cut = []
    for q, turn, flip in (((0, 0, k, h), 0, 0), ((0, 0, w, k), 1, 0), ((w - k, 0, w, h), 0, 1), ((0, h - k, w, h), 1, 1)):
        a = np.asarray(im.crop(q), np.int16); a = a.transpose(1, 0, 2) if turn else a; a = a[:, ::-1] if flip else a; e = max(m, len(a) // 50); a = a[e:-e]
        c = np.median(a[:, 1], 0); light = (np.abs(a - c).max(2) <= 24).mean(0) if c.min() >= 150 and c.max() - c.min() <= 26 else np.zeros(a.shape[1]); light[0] = max(light[0], light[1] * (c.min() >= 230)); n = 0  # the outermost row of pixels may be mixed with the ground of the scan ('Evolution'); grey behind black is the hair line round a white cover ('The Wright Brothers')
        while n < k and light[n] >= 0.93: n += 1
        s = n
        while s < k and light[s] > 0.5 and s - n < 2: s += 1  # the soft edge
        sharp = n and (np.abs(a[:, min(n + 2, k - 1)] - a[:, n - 1]).max(1) > 40).mean() >= 0.8  # not the shade at the edge of Bastei's e-books
        cut.append(s + (1 if s < n + 2 else 0) if sharp and s <= (m if c.min() >= 235 else 0.012 * w) and light[s + 1] <= 0.15 and light[s + 1:].mean() <= 0.35 else 0)
    l, t, r, b = cut
    return (l, t, w - r, h - b) if max(cut) >= 0.004 * w + 1 else None


def grey2368(im):
    """F2368 (12 covers of the stock are the black-and-white copy an e-reader makes of a coloured one, 'White Sand', 'Soulsworn'): nothing on the picture has a colour. 10 of the 22 of the stock are drawn so ('Sin City' style): it only starts a
    search, and only the same picture in colour takes its place."""
    w, h = im.size
    if not 1.15 < h / max(w, 1) < 2.2: return False
    p = sorted(max(q) - min(q) for q in im.convert('RGB').resize((120, 180), 4).getdata()); return p[int(0.995 * len(p))] <= 6


CUT2366 = {'FRAME': frame1695, 'STRIP': strip2366, 'LINE': line2367}


SHAPE_KEYS = ('k', 'b', 'w', 'r', 's', 'sp', 'ln', 'gr')


def shapes1690(im):
    r = {'g': SHAPES}
    try:
        for k, f in (('k', imprint1690), ('b', box1694), ('w', frame1695), ('r', bars1699), ('s', slant1930), ('sp', strip2366), ('ln', line2367), ('gr', grey2368)):
            if f(im): r[k] = 1
    except Exception as e: logging.warning(f"   🖼️ The shapes of a cover could not be looked at ({type(e).__name__}: {e})")
    return r


STOP = frozenset('the a an and of in on to for at by with from der die das ein eine und des den dem im von zu vom zur zum mit auf aus or is it its'.split())
_SAME = str.maketrans('015|l', 'oisii')  # what the reader mixes up


def fold(t):
    import unicodedata
    return re.sub(r'[^a-z0-9]+', ' ', unicodedata.normalize('NFKD', str(t or '').replace('ß', 'ss').replace('&', ' and ')).encode('ascii', 'ignore').decode().lower().replace("'", '')).strip()


def _k(t): return fold(t).replace(' ', '').translate(_SAME)


def _near(a, s):
    """How well the word stands somewhere in the text s (both as _k), 0 - 1."""
    import difflib
    if not a or not s: return 0.0
    if a in s: return 1.0
    n = len(a); best = 0.0
    for m in (n - 1, n, n + 1):
        for i in range(0, max(1, len(s) - m + 1)):
            p = s[i:i + m]
            if len(set(a) & set(p)) * 2 < len(set(a)): continue
            q = difflib.SequenceMatcher(None, a, p, False)
            if q.real_quick_ratio() > best and q.quick_ratio() > best: best = max(best, q.ratio())
    return best


class Text:
    """The lettering of one cover, ready for questions."""

    def __init__(self, x, names=()):
        self.x = [(t, c, X, Y, h) for t, c, X, Y, h in x or [] if c >= 50 and (_k(t) or CJK.search(t))]
        names = self.names = [_k(w) for n in names for w in fold(n).split() if len(w) >= 3]
        self.sure = [r for r in self.x if r[1] >= 80 and len(_k(r[0])) >= 2]
        rows = sorted(self.x, key=lambda r: (r[3], r[2])); bycol = sorted(self.x, key=lambda r: (r[2] // 200, r[3]))
        self.plain = '|'.join(_plain(r[0]) for r in rows if r[1] >= 70); self.flat = self.plain.replace('|', '')
        # 'New York Times bestselling author of HALF A KING': another book's name in a line of praise
        self.praise = set()
        for i, r in enumerate(rows):
            if re.search(r'author|autor|bestsell|winner|preis|netflix|motionpicture|hitseries|inspired|sequelto|prequelto|includes|companion|worldof', _plain(r[0])):
                self.praise.add(r)
                for q in rows[i + 1:i + 3]:
                    if q[4] <= 1.4 * r[4] and q[3] - r[3] <= 2.6 * max(r[4], q[4]): self.praise.add(q)
        self.all = [''.join(_k(r[0]) for r in o if (r not in self.praise or r[4] >= 40) and not self._name(r, names)) for o in (rows, bycol)]
        self.tall = max((r[4] for r in self.sure), default=0)

    @staticmethod
    def _name(r, names):
        """The line is (a part of) the author's name: 'HEITZ' is no 'Herz'."""
        rest = _k(r[0])
        for n in names: rest = rest.replace(n, '', 1)
        return len(rest) <= max(1, len(_k(r[0])) // 4)

    def like(self, w, q=0.8):
        """A long word that no English or German one resembles, also misread by a letter or two."""
        return any(_near(_k(w), _k(r[0])) >= q for r in self.x if r[1] >= 75)

    def near(self, w):
        """Could the word stand there (outside a line of praise)? -> 0 - 1"""
        k = _k(w)
        if any(k in a for a in self.all): return 1.0
        if len(k) > 4: return max(_near(k, a) for a in self.all)
        return max((_near(k, t) for r in self.x if r not in self.praise for t in (_k(q) for q in fold(r[0]).split()) if abs(len(t) - len(k)) <= 1), default=0.0)  # a short word: 'herz' is no part of 'ruckkehrderzwerge'

    def murky(self, h):
        """There is lettering of about this height or more that was not read well: our title may be there."""
        return any(50 <= c < 85 and hh >= 0.5 * h and len(_k(t)) >= 3 and not self._name((t,), self.names) for t, c, _, _, hh in self.x)

    def stands(self, w, praise=False):
        """The word surely stands there -> its lines."""
        k = _k(w); out = []
        for r in self.sure:
            if not praise and r in self.praise: continue
            toks = [q.translate(_SAME) for q in fold(r[0]).split()]
            if k in toks or len(k) >= 5 and (k in _k(r[0]) or any(abs(len(q) - len(k)) <= 1 and len(k) >= 7 and _near(k, q) >= 0.9 for q in toks)): out.append(r)
        return out


def _plain(t): return re.sub(r'\s+', '', fold(t))


def content(t): return [w for w in dict.fromkeys(fold(t).split()) if w not in STOP and (len(w) > 2 or w.isdigit())]


RE_READ = re.compile(r'(?<!well)(?<![bdp])(?<!th)read\|?[be8h]y(?!(?:the|over|more|many|\d|\|)*(?:million|thousand|everyone))')  # with the ends of the lines: 'THE ROAD | READ BY', not 'A TIME OF DREAD | BY'
RE_AUDIO = re.compile(r'(?:narrated|perf.r..d|perfor.e.)by|(?<!complete)(?<!completeand)unabridged(?!(?:edition|text|classic|original|republication))|audiobook|onlyfromaudible|gelesenvon|ungekurzt|horbuch|audiocassette|livereading')
RE_PROOF = re.compile(r'uncorrected(?:proof|manuscript|page|text)|advance(?:d)?(?:reading|reader|readers|review|uncorrected)(?:copy|copies|edition|proof)|temporarycover|(?:isnot|not)theactual(?:book)?cover|covernotfinal|finalcovertocome|placeholdercover|covertocome')
RE_STAGE = re.compile(r'adaptedforthestage|basedon(?:the|a|an)?(?:novel|story|book|shortstory|novella)by|basedona(?:short)?story|methuendrama|criticalscripts|teachingactivities|stageadaptation|playscript|abgcnotes|(?<!with)(?<!witha)(?<!includes)(?<!includesa)(?<!includinga)studyguide|sparknotes|cliffsnotes')
RE_FILM = re.compile(r'^(?!.*(?:author|voyager|books|press|publish)).{4,30}presents$')
RE_BLANK, BLANK_TALL = re.compile(r'intageebooks'), 75  # F1221: the publisher's empty form in the file: its mark, the title and the author in small type; a cover has its title in large letters
RE_PROGRAM = re.compile(r'^(?:overdrive)?readerworks$|^booklassic$|^coverdesignedbycalibre|^(?:nocover|coverimage|imagenot|nocoverimage)(?:available)?$')
CJK = re.compile(r'[\u3040-\u30ff\u3400-\u9fff\uac00-\ud7af]')
# words of a cover that stand in one language only (no English or German one); two of them, or one publisher / one word for 'novel'
FOREIGN = frozenset('''una uno unos unas los las del por para con sus nueva obra autor autora desde sobre como mas pero ganador novelas historia libro
il lo gli della dello delle degli dei nel nella che non piu dal sono romanzi storia autore bestseller traduzione
le les aux est dans pour sur avec une par qui nous vous histoire livre auteur traduit traduction prix
het een van voor zijn niet naar ook meer boek schrijver
krotka jutra wydanie przedmowa kratki breve futuro edizione
jest nie sie oraz przez dla tom autorka powiesci ksiazka dowodcy misji wyprawa
roky kniha knihy pribeh zgodovina kratka prihodnosti avtor uma dos das nao os seu livro
och att det som inte ett boken
'''.split()) - STOP - frozenset('das die der van sur non los las de le per con as os il lo est het tom som ii een par una bestseller sono prix dos les dei'.split())
GERMAN = frozenset('der die das und nicht aus dem eine einer eines ist mit von fur ubersetzt deutsch deutschen spiegel piper'.split()) - {'die'}  # 'A Thriller' / 'an invitation to die for' is English


GENERIC = frozenset('book books buch band teil volume vol novel novels roman romane litrpg gamelit progression fantasy adventure adventures story stories tale tales series saga trilogy omnibus collection complete edition isekai cultivation part one two three four five six seven eight nine ten first second third last new light'.split())

# F1462 ('Reckless', 2026-12-25: a green sticker 'SPECIAL SNEAK PREVIEW!' on the cover in the file): the picture of an advance edition. Only as lines of its own; three of our covers promise a 'sneak peek' of another
# book, that is the final cover: nothing is said as soon as anything on it may announce something inside
RE_PREVIEW1462 = re.compile(r'(?:^|\|)special\|*[a-z]?sneak\|*p?review[iltj1]?(?:\|(?!of|from|for|inside|in|at|to|on|chapter)|$)')  # review: at 300 - 400 px width the same sticker reads 'PREVIEWI', 'PREVIEWT', 'REVIEW': a small copy of it was taken as the better cover
RE_INSIDE1462 = re.compile(r'nclud|featur|inside|bonus|plus|contain|with|dontmiss|chapter|excerpt|sequel|next|continue|coming|peek|previewof')


# F1560 ('The Return of the King' as 'The Rerurn of the Ring', 'Edited by: Rafat Allam / Al-Mashreq eBookstore'): a shop's own make. Read on the line as it stands: without the spaces 'THE BOOKSTORE' ends in 'ebookstore', too
RE_SHOP1560 = re.compile(r'(?:(?<![^\W\d_])[eE]-?|(?<![^\W\d_])e |(?<=[a-z])(?<![Tt]h)e(?=B))[bB][oO]{2}[kK]s?[ -]?(?:[sS](?:tore|TORE|hop|HOP)|[lL](?:aden|ADEN))s?\b')
RE_STORE1560, RE_MADE1560 = re.compile(r'(?:book|buch)s?(?:store|shop|laden|handlung)$'), re.compile(r'^(?:edited|formatted|converted|digiti[sz]ed|designed|published)by')
# F1561 ('Der Trafikant' 'eBOOK / KEIN & ABER', 'The Blood of Gods' 'EBOOK EXCLUSIVE CONTENT', 'Die Akte Vaterland' 'KiWieBook'): the label is the whole line, at most one word (the publisher's) in front of it. 'This e-book explains
# the ending' and 'Tantor Audio & eBook Classics' are none. 'E BOOK' in capitals is what is left of 'THE BOOK'. 'KiWie Book': the same corner read from copies 500 - 1200 px high
RE_LABEL1561 = re.compile(r"(?:(?:(?!the )[\w&.'’-]{3,15} )?e-?|(?:kiwi|piper|knaur|droemer|ullstein|heyne|rowohlt|fischer) ?e[ -]?)books?(?:[ .:-]*(?:exclusive(?: ?content)?|exklusiv|edition|ausgabe|original|only))?[ .!]*", re.I)


# F1691 ('Unbroken', 'The Code Breaker', 'True Grit'): the edition retold for children. F1692 ('... Slime, Vol. 4' with 'The Ways of the Monster Nation 4'): the credits of a manga name the author of the 'Original Story'
RE_SCHOOL2363 = re.compile(r'reclamxl|textundkontext|lekt(?:u|ue|ü)reschl(?:u|ue|ü)ssel|textausgabe|k(?:o|oe|ö)nigserl(?:a|ae|ä)uterung|schulausgabe|interpretationshilfe|einfachdeutsch|hamburgerlesehefte|yorknotes|sparknotes|cliffs?notes|gradesaver'
                           r'|studyguide(?:to|for)|(?:study|student|school|schools|annotated|criticalstudies)edition|theannotated|fullyannotated|nortoncritical')  # F2363
RE_YOUNG1691 = re.compile(r'(?:adapted|abridged|edited|retold)for(?:young(?:er)?(?:readers|adults|people)|children|kids)|young(?:reader|adult)s?(?:edition|adaptation|version)')
RE_YOUNG_NAME1691 = re.compile(r"(?i)\byoung (?:reader|adult)[’']?s?[’']? (?:edition|adaptation|version)\b|\badapted for (?:young|younger|children|kids)\b")


def manga1692(T, own):
    """F1692: 'Original Story: ...' and 'Character Design: ...' as two lines of their own -> the first. 'Your Name.' (the novel to the film) names only the original story."""
    if re.search(r'manga|comic|graphicnovel', own): return None
    a, b = (next((r[0] for r in T.x if len(_k(r[0])) >= len(w) - 2 and _near(w, _k(r[0])[:len(w) + 2]) >= 0.8), None) for w in ('originalstory', 'characterdesign'))
    return a if a and b else None


def parts1693(T):
    """F1693 ('The Picture of Dorian Gray', 'The Scarlet Pimpernel'): 'Parts Edition' in the last line = Delphi Classics' own form (a photo of the author, title and name on black), the same for every work.
    Review ('White Fang', offered by Apple): title and author on blue and white with 'University of Oxford Text Archive'; no cover of the stock names one of the two."""
    if m := re.search(r'oxfordtextarchive|projectgutenberg', T.flat): return m.group(0)
    return next((r[0] for r in T.sure if r[3] >= 940 and _plain(r[0]) == 'partsedition'), None)


def shop1560(T, own):
    """F1560: the line of a shop that made this cover itself -> the line or None. A bookshop in the title ('The Haunted Bookstore') or in a line of praise ("author of Mr. Penumbra's 24-Hour Bookstore") says nothing: only an 'eBookstore', or a shop right below 'Edited by'."""
    if re.search(r'store|shop|laden|handlung', own): return None
    for r in T.sure:
        if r in T.praise: continue
        if RE_SHOP1560.search(r[0]) and not re.search(r'(?i)#|\bn(?:o|r)\.? ?\d|\b(?:kindle|amazon|apple|kobo|nook|available|erh(?:ä|a)ltlich)\b', r[0]): return r[0]  # '#1 IN THE KINDLE EBOOK STORE' is advertising on a publisher's cover
        if RE_STORE1560.search(_plain(r[0])) and any(RE_MADE1560.search(_plain(q[0])) and 0 <= r[3] - q[3] <= 2.5 * max(r[4], q[4]) for q in T.sure): return r[0]
    return None


def label1561(T, own):
    """F1561: an 'eBook' label or bar at the upper or lower edge -> the line or None. The 'e' in a coloured circle is a picture to the reader ('Tintenherz', 'Tintenblut', 'Die Farbe der Rache'): what is left is 'book' in small letters,
    alone in its row at the very bottom ('BOOK' / 'Book' there is the number of the volume: 'BOOK | FIVE')."""
    if 'ebook' in own: return None
    for r in T.sure:
        t = r[0].strip()
        if r in T.praise or 180 < r[3] < 820 or r[4] < 30: continue  # small type is a publisher's mark on its real cover (F1221: 'VINTAGE eBOOKS', 18); the labels are 44 - 75 of 1000 high
        if RE_LABEL1561.fullmatch(t) or re.match(r'e [bB]', t) and 'thebook' not in own and RE_LABEL1561.fullmatch('e' + t[2:]): return t
        if t == 'book' and r[1] >= 95 and r[3] >= 880 and not own.endswith('book') and not any(q is not r and q[1] >= 60 and abs(q[3] - r[3]) <= 0.8 * r[4] for q in T.x): return 'e-book logo'
        # F1586 ('Steinernes Fleisch' 2026-12-25): the circle read as two pieces, a small 'e' right above 'book'; it covers the title, so a title line stands in the same row. Not a 'book' of the title ('The Book Thief'), nor the end of a word in letters one below the other ('t', 'h', 'e')
        if t == 'book' and r[1] >= 95 and 'book' not in own and sum(len(q[0].strip()) == 1 and q[0].strip().isalpha() and abs(q[2] - r[2]) <= 100 for q in T.x) == 1 and any(q[0].strip() == 'e' and q[1] >= 95 and abs(q[2] - r[2]) <= 100 and 0 < r[3] - q[3] <= 2 * r[4] and q[4] >= r[4] for q in T.x): return 'e-book logo'
    return None


def title1562(T, b, others):
    """F1562 ('The Return of the King' with 'The Rerurn of the Ring' on it): a slip made of two titles. other_book() asks for ALL the words of the other work ('Fellowship' is not there) and nameless() for a cover without ANY word of ours ('Return' is
    nearly there), so both let it pass. Here: the two words before ours are there, and right behind them, large, stands the word another work of the author has at that very place ('of the Ring'). One such word may be the
    reader's mistake ('King' / 'Ring'; 'The Android's Dream' was read as 'Team'): a second word of our title must be missing in its right spelling, too. -> that other title or None"""
    own = fold(re.sub(r'\s*[(\[][^()\[\]]*[)\]]', '', b['t'])).split(); known = {_k(w) for v in (b['t'], b.get('sub'), *(n for n, _ in b.get('s') or []), *(b.get('a') or [])) for w in fold(v).split()}
    lost = [w for w in dict.fromkeys(own) if len(w) >= 4 and w not in STOP and w not in GENERIC and not w.isdigit() and not T.stands(w, praise=True)]
    if len(lost) < 2: return None
    said = [f' {fold(o)} ' for o in others]
    for key in (lambda r: (r[3], r[2]), lambda r: (r[2] // 200, r[3])):
        toks = [(w, r) for r in sorted(T.sure, key=key) if r[4] >= 0.5 * T.tall and r not in T.praise for w in fold(r[0]).split()]
        for i in (i for i in range(2, len(own)) if own[i] in lost):
            for j in range(2, len(toks)):
                w, r = toks[j]
                if len(w) < 4 or r[1] < 88 or _k(w) in known or w in GENERIC or [toks[j - 2][0], toks[j - 1][0]] != own[i - 2:i]: continue
                if o := next((o for o, f in zip(others, said) if f' {own[i - 2]} {own[i - 1]} {w} ' in f), None): return o
    return None


def alone1220(T, b, o, new, ours):
    """F1220: o stands in the library, and is the only other volume named on the cover. An omnibus of the series' name (#1-3) or a list of the volumes names several."""
    sure = b.get('sure') or (); new = {_k(w) for w in new}
    if o not in sure or any(re.search(r'\d\s*[-–]\s*\d', str(q or '')) for _, q in b.get('s') or []): return False
    for t in sure:
        w = {_k(x): x for x in content(t) if len(x) >= 4 and _k(x) not in ours and not x.isdigit() and x not in GENERIC}
        if w and not (w.keys() <= new or new <= w.keys()) and all(T.stands(x) for x in w.values()): return False
    return True


def other_book(T, b, others):
    """The title of another work of the author stands on the cover, ours does not. others: [title] -> that title or None."""
    title = fold(b['t']); mine = {_k(w) for w in content(title)}; series = {fold(n) for n, _ in b.get('s') or []}
    known = {_k(w) for v in (b.get('sub'), *(n for n, _ in b.get('s') or []), *(b.get('a') or []), *(b.get('n') or [])) for w in content(v)}
    if not mine or T.tall < 25: return None
    counted = bool(re.search(r'\d|\b(?:book|volume|vol|band|teil|part)\b', title))  # 'Hell Mode: Volume 3': the number makes the book, not the words
    first = title in series and not counted  # 'The Remaining', the first book of the series of that name: its title is on every volume
    for o0 in others:
        o = o0; head, _, tail = re.sub(r'\s*[(\[][^()\[\]]*[)\]]', '', str(o)).partition(':')
        if set(fold(tail).split()) & GENERIC: tail = ''  # 'A Crafting LitRPG' is no name
        o = f'{head}:{tail}' if tail else head; same = fold(head) in (title, *series)
        if same and counted: continue
        words = [(o, content(o))] + ([(tail, content(tail))] if tail and same and first and len(content(tail)) <= 3 else [])
        if same and first: words = words[1:]  # only what stands behind the name of the series counts
        for _, ow in words:
            ok = {_k(w) for w in ow}; new = [w for w in ow if _k(w) not in mine and _k(w) not in known and not w.isdigit() and w not in GENERIC]
            if not new or not any(len(w) >= 4 for w in new): continue
            got = {w: T.stands(w) for w in new}
            if not all(got.values()): continue
            low = min(max(r[4] for r in v) for v in got.values())  # the height of its smallest word
            if len(new) == 1 and low < 40: continue  # one word in small type: a blurb
            own = [w for w in content(title) if _k(w) not in ok and _k(w) not in known and not w.isdigit() and w not in GENERIC]
            if first and (len(new) > 1 or len(new[0]) >= 6) and low >= max(40, 0.2 * T.tall) and (low >= 0.33 * T.tall or alone1220(T, b, o0, new, mine | known)): return o  # F1220: 'Nachtland' small below 'Die Seiten der Welt'
            if own:  # 'Half a King' / 'Half the World': nothing of our own words may be there, not even roughly
                if max(T.near(w) for w in own) >= 0.62 or T.murky(low): continue
                shared = [w for w in ow if _k(w) in mine and not w.isdigit()]
                if not all(T.near(w) >= 0.62 for w in shared): continue
                if len(new) == 1 and not shared and len(_k(new[0])) < 6: continue
            elif not counted and mine <= ok and o0 in (b.get('sure') or ()):  # the other one is known for certain as a second work (certain()): Hardcover has many a book twice, 'Tom Clancy Power and Empire'; 'The Thief' / 'Return of the Thief': our title is a part of the other one: its other words stand beside ours, about as large
                if not all(T.stands(w) for w in content(title)): continue
                m = max(max(r[4] for r in T.stands(w)) for w in content(title))
                if low < 0.33 * m or low < 45: continue
            else: continue
            return o
    return None


# F2874 ('Iron Man: Extremis' with 'HOMEM DE FERRO EXTREMIS'): how a franchise is called abroad. Only where the English name is part of our title.
ABROAD2874 = {'iron man': ('homem de ferro', 'hombre de hierro', 'uomo di ferro', 'homme de fer'), 'spider man': ('homem aranha', 'hombre arana', 'uomo ragno', 'homme araignee', 'spindelmannen'), 'spiderman': ('homem aranha', 'hombre arana', 'uomo ragno'),
              'avengers': ('vingadores', 'vengadores', 'vendicatori', 'vengeurs', 'racher'), 'guardians of the galaxy': ('guardioes da galaxia', 'guardianes de la galaxia', 'guardiani della galassia', 'gardiens de la galaxie'),
              'captain america': ('capitao america', 'capitan america'), 'black panther': ('pantera negra', 'pantera nera', 'panthere noire'), 'black widow': ('viuva negra', 'viuda negra', 'vedova nera', 'veuve noire'), 'fantastic four': ('quarteto fantastico', 'cuatro fantasticos', 'fantastici quattro', 'quatre fantastiques'),
              'wonder woman': ('mulher maravilha', 'mujer maravilla'), 'justice league': ('liga da justica', 'liga de la justicia'), 'star wars': ('guerra nas estrelas', 'guerra de las galaxias', 'guerre stellari', 'guerre des etoiles', 'krieg der sterne'), 'planet of the apes': ('planeta dos macacos', 'planeta de los simios', 'pianeta delle scimmie', 'planete des singes'),
              'the walking dead': ('muertos vivientes',), 'doctor strange': ('doutor estranho', 'doctor extrano', 'dottor strange', 'docteur strange')}


def abroad2874(T, b):
    """The franchise's name in another language stands on the cover, its two big words sure, and the English one does not. -> the foreign name or None"""
    t = f" {fold(b['t'])} "; big = {w for r in T.sure if r[1] >= 85 and r not in T.praise for w in fold(r[0]).split()}
    for en, ways in ABROAD2874.items():
        if f' {en} ' not in t or all(T.near(w) >= 0.9 for w in en.split() if len(w) >= 3 and w != 'the'): continue
        for x in ways:
            w = [y for y in x.split() if len(y) >= 3]
            if w and f' {x} ' not in t and set(w) <= big: return x
    return None


def again2915(t):
    """F2915 ('Iron Man: Extremis' with 'Homem de Ferro' on its cover was judged before F2874): the covers of these franchises alone are judged once more, not all 5,400. -> the mark behind the number of the rules"""
    t = f" {fold(str(t or ''))} "; return 'a' if any(f' {en} ' in t for en in ABROAD2874) else ''


def foreign(T, b, titles=()):
    """The lettering is in another language than the book -> what tells it, or None. titles: [title] of the book's editions in other languages."""
    if b.get('lang') == 'english' and (x_ := abroad2874(T, b)): return x_
    lang = b.get('lang'); own = f" {fold(' '.join([str(b['t']), str(b.get('sub') or ''), *(n for n, _ in b.get('s') or []), *(b.get('a') or []), *(b.get('n') or []), str(b.get('pub') or '')]))} "
    if lang not in ('english', 'german'): return None
    cjk = [c for t, c_, *_ in T.x if c_ >= 75 for c in CJK.findall(t)]
    long_ = [w for w in content(b['t']) if len(w) >= 4]
    if len(set(cjk)) >= 4 and long_ and not any(T.near(w) >= 0.8 for w in long_): return ''.join(cjk[:8])
    for w in LONG_FOREIGN:
        if _k(w) not in _k(own) and (T.like(w) if w == 'wydawnictwo' else _k(w) in _k(T.flat)): return w
    if (m := re.search(r'tom[eo]\d+(?:\||$)', T.plain)) and lang == 'english': return m.group(0)
    if lang == 'german' and any(r[1] >= 80 and re.match(r'translated', _plain(r[0])) for r in T.x): return 'translated'
    toks = {w: r for r in T.sure if r[1] >= 85 for w in fold(r[0]).split()}
    for w in toks:
        if (w in PUB_FOREIGN or lang == 'english' and w in PUB_GERMAN) and f' {w} ' not in own: return w
    if lang == 'english':
        for r in T.sure:
            if fold(r[0]) in ('roman', 'thriller roman', 'romano') and r[1] >= 85 and ' roman ' not in own: return r[0]
    hit = [w for w in toks if w in FOREIGN and f' {w} ' not in own]
    if len(hit) >= 2: return ' '.join(hit)
    if lang == 'english':
        hit = [w for w in toks if w in GERMAN and f' {w} ' not in own]
        if len(hit) >= 2: return ' '.join(hit)
    if lang == 'german':
        hit = [w for w in toks if w in ENGLISH and f' {w} ' not in own]
        if len(hit) >= 3 or re.search(r'translatedby|bestsellingauthor|(?:^|\|)anovel(?:\||$)', T.plain): return ' '.join(hit) or 'English'
    for t in titles:
        new = [w for w in content(t) if f' {w} ' not in own and len(w) >= 4]
        own_ = [w for w in content(b['t']) if w not in fold(t).split()]
        if new and own_ and all(T.stands(w) for w in new) and max(T.near(w) for w in own_) < 0.62: return t
    return None


ENGLISH = frozenset('the and of by from with author bestselling novel'.split())  # not 'New York Times': it stands on German covers
PUB_FOREIGN = frozenset('ediciones edizioni wydawnictwo uitgeverij gallimard mondadori einaudi feltrinelli debolsillo planeta minotauro novela romanzo powiesc traduit narrativa bragelonne calmann rowling'.split()) - {'rowling'}
LONG_FOREIGN = ('przedmowa', 'wydawnictwo', 'dadori', 'feltrinelli', 'debolsillo', 'uitgeverij', 'wyprawa', 'ksiazka', 'powiesc', 'zgodovina', 'dowodcy', 'swiatowy')  # F2561: 'Shantaram', 'SWIATOWY BESTSELLER'
PUB_GERMAN = frozenset('heyne goldmann knaur blanvalet lubbe rowohlt suhrkamp ullstein droemer klettcotta lyx ubersetzt'.split())  # not alone: Piper (a name), Deutsch (Andre Deutsch, London)


RE_ISSN2272, RE_ISSUE2272 = re.compile(r'issn\|?:?\|?\d{4}-?\d{3}[\dx]'), re.compile(r'(?:^|\|)(?:issue|heft|ausgabe)(?:no\.?|nr\.?|#)?\|?\d{1,3}(?:\||$)')
RE_BESIDE2273 = re.compile(r'(?:introduction|foreword|afterword|preface|illustrat\w*|starring|translated|edited|vorwort|nachwort|with|and|mit|und|by|von|for|from)\|?$')


def magazine2272(T, own):
    """F2272 ('The Lady of Crows', a story, showed 'Grimdark Magazine' issue 10, where it was first printed): the cover of a magazine. Its number for periodicals (ISSN) stands on no book; 'Issue 10' as a line of its own only when no
    word of the title can be read (a comic's volume has its title there). Praise 'O, The Oprah Magazine' says nothing (11 covers)."""
    if m := RE_ISSN2272.search(T.plain): return m.group(0)
    return m.group(0).strip('|') if (m := RE_ISSUE2272.search(T.plain)) and own and not any(T.near(w) >= 0.8 for w in own) else None


def stranger2273(T, b):
    """F2273 ('Lord of the Clans' by Christie Golden: 'DON PERRIN', the author it was announced with): our title stands there, our author nowhere, and a line of its own is exactly a first name (somebody of the library has it) and a
    last one. The right book in a picture that was never printed: only a better one takes its place. Not: a name with a mark, a bracket or a comma ('- JEREMY'), a line behind 'with an introduction by' / 'starring', a cut-off or
    initialled form of ours, a name of the title, series, reader or publisher. E-books only: Audible's yellow corner cuts the authors' names off. 10,000 stored letterings: this one."""
    names = [fold(a).split() for a in b.get('a') or [] if len(fold(a).split()) >= 2]
    if not names or len(names) != len(b.get('a') or []) or any(len(n[-1]) < 4 for n in names): return None
    if any(_near(_k(w), _k(T.flat)) >= 0.6 for n in names for w in (n[0], n[-1]) if len(w) >= 3) or any(CJK.search(r[0]) for r in T.x): return None
    words = content(b['t']); rows = sorted(T.x, key=lambda r: (r[3], r[2]))
    if not words or not all(T.near(w) >= 0.8 for w in words): return None
    ours = set(fold(' '.join([b['t'], b.get('sub') or '', b.get('pub') or '', *(b.get('n') or []), *(n for n, _ in b.get('s') or [])])).split())
    for i, r in enumerate(rows):
        w = fold(r[0]).split()
        if r[1] < 90 or r[4] < 30 or len(w) != 2 or not re.fullmatch(r"[^\W\d_]{2,} [^\W\d_][\w'’-]+", r[0].strip()) or ours & set(w) or r in T.praise: continue
        if w[0] in (_S.get('given') or ()) and not (i and RE_BESIDE2273.search(_plain(rows[i - 1][0]))): return r[0]
    return None


def cut1231(T, b):
    """F1231 ('What Stalks the Deep': 'WHA' / 'STA' at the right edge, nothing else - a picture cut off in the e-book file): all large lettering but the author's name are beginnings of the title's words, two or
    more, in the title's order, each reaching the right edge; none of these words nor its missing end stands anywhere. One such line is no proof: a misread or drawn last letter ('INKSPEL', 'UPROOT ED', 'FACT / FUL / NESS')
    looks the same, and so does an ornamented first letter at the left edge ('EMONIC' / 'REE': seven volumes of 'Reborn as a Demonic Tree'). -> what tells it or None"""
    big = [r for r in T.sure if r[4] >= max(80, 0.5 * T.tall) and not T._name(r, T.names)]
    if b.get('audio') or len(big) < 2: return None
    words, at, lost = [_k(w) for w in fold(b['t']).split()], -1, 0
    for r in sorted(big, key=lambda r: r[3]):
        k = _k(r[0]); n = next((n for n, w in enumerate(words) if n > at and len(w) > len(k) >= 2 and w.startswith(k)), None)
        if n is None or k in words or r[1] < 90 or r[2] + 0.45 * len(k) * r[4] < 900: return None  # a letter is about 0.6 of its height wide, the picture 1.5 times as high as wide
        if any(words[n] in a for a in T.all) or len(e := words[n][len(k):]) >= 2 and any(_k(q[0]).startswith(e) for q in T.x): return None
        at = n; lost = max(lost, len(e))
    return ' / '.join(r[0] for r in big) if lost >= 2 else None  # one letter off each line: misread, not cut off (20 of 230 right covers whose title fills the width would look like that)


# F2278: German covers, too ('Ungekürzte Lesung mit | Peter Simonischek', 'Simon Jäger | liest')
RE_BY1260 = re.compile(r'^(?:complete(?:and)?|an?)?(?:unabridged)?[il]?(?:(?:read|narrated|performed)by|(?:(?:un)?gekurzte|autorisierte|vollstandige)*(?:lesung(?:mit|von)|(?:vor)?gelesenvon|gesprochenvon)|es(?:liest|lesen))(.*)$')
RE_SAID1260 = re.compile(r'(?i)^.*?(?:(?:read|narrated|performed)\s*by|lesung\s*(?:mit|von)|gelesen\s*von|gesprochen\s*von|es\s*(?:liest|lesen))\W*')
RE_READS2278 = re.compile(r'^liest[a-z]{0,2}$|^(.{6,})liest$')
RE_NOBODY1260 = re.compile(r'nominee|winner|award|author|bestsell|cast$|various|others|ensemble|onlyfrom|audible|autor(?:in|en|innen)?$|narrators?$|specialguests?|guests$|voices$|stimmen$|(?:schau)?spieler[a-z]{0,5}$|sprechern$|sprecherinnen$|verteilt\w*rollen|rollen$|(?:actors|readers|performers)$|^(?:the|an?|your|his|her)[a-z]*$')
RE_PART1260 = re.compile(r'introduction|foreword|afterword|preface|epilogue|prologue|excerpt|interview|bonus|essay|witha?note|vorwort|nachwort')


def official3562(asin):
    """F3562: all readers Audible itself names for the recording with this ASIN (kept answer; the book may list only some of them). `book_of` takes them only when one of ours is among them: else the ASIN is another recording's, or our reader is wrong, and the picture is judged as before."""
    if not asin: return []
    if 'heard' not in _S: _S['heard'] = {a['asin']: [str(n) for n in a.get('narrators_raw') or []] for e in list(A.SOURCE_STATE.values()) if isinstance(e, dict) and isinstance(a := e.get('aud'), dict) and a.get('asin')}
    return _S['heard'].get(asin) or []


def reader1260(x, b, first=None):
    """F1260 ('Master of the Senate', read by Grover Gardner, with 'READ BY STEPHEN LANG'): the reader an audiobook's cover names in a line of his own ('read by / narrated by / performed by X', the name on the
    same line or right below), when he is certainly none of ours. A misread or half hidden name is the rule on Audible's covers (the yellow corner: 'TIM GERARD REY', 'PERFORMED BY MATTHEW', 'NICK PO'), so nothing of
    any reader or author of ours may stand anywhere on the cover, not even roughly, and what stands there must begin with a first name the library knows ('JAMIEBELL', 'CHARLLS KIATIN'). Nothing for a cast, a
    reader we do not know, or a cover with a part of its own ('Introduction read by the author'). 4,901 covers: 2,790 name a reader, 7 another one, all seven read. -> his name as it was read, or None"""
    ours = [n for n in b.get('n') or [] if len(fold(n).split()) > 1]; first = _S.get('first') if first is None else first
    if not b.get('audio') or not first or not 1 <= len(b.get('n') or []) <= 4 or len(ours) < len(b['n']) or any(RE_NOBODY1260.search(_plain(n)) for n in ours): return None
    ours = [*ours, *(b.get('also') or [])]  # F3562: a name of Audible's own list is no other reader
    known = {k: k for k in map(_k, first)}; rows = sorted((r for r in x or [] if r[1] >= 50 and _k(r[0])), key=lambda r: (r[3], r[2]))
    if any(RE_PART1260.search(_plain(r[0])) for r in rows): return None
    def person(s):
        """'jamiebell' -> 'bell': what stands behind a first name; '' = the first name alone, None = no name."""
        s = _k(s); n = max((n for n in range(3, len(s) + 1) if s[:n] in known or n >= 7 and any(abs(len(k) - n) <= 1 and k[0] == s[0] and _near(k, s[:n]) >= 0.85 for k in known)), default=0)
        return s[n:] if n else None
    for r in rows:
        m = RE_BY1260.match(_plain(r[0])); n_ = None if m or r[1] < 85 else RE_READS2278.match(_plain(r[0]))
        if r[1] < 85 or not m and not n_: continue
        if n_:  # F2278: 'X liest': the name stands before the word, or right above it
            up = [q for q in rows if q is not r and q[1] >= 85 and 0 < r[3] - q[3] <= 2 * max(r[4], q[4]) and abs(q[2] - r[2]) <= 150 and 0.5 * r[4] <= q[4] <= 2 * r[4]]
            said = [re.sub(r'(?i)\s*liest\W*$', '', r[0])] if n_[1] else [up[-1][0]] if up else []
            if not said: continue
        else: said = [re.sub(r'(?i)\W*[I|l]?\W*(?:an\s*)?unabridged.*$', '', RE_SAID1260.sub('', r[0]))] if m[1] else []
        last = r
        for q in rows:  # below it, as long as only a first name stands there
            if n_ or said and person(''.join(said)) != '' or len(said) > 1: break
            if q is r or not 0 < q[3] - last[3] <= 2.4 * max(q[4], last[4]) or abs(q[2] - r[2]) > 150 or not 0.5 * r[4] <= q[4] <= 2.5 * r[4]: continue
            if q[1] < 85: break
            said.append(q[0]); last = q
        name = ' '.join(said)
        # 'ELAINA ERIKA DAVIS': no first name the library knows, but a clearly read line with a name in separate words
        clear = r[1] >= 95 and len(said) == 1 and re.fullmatch(r"(?:[^\W\d_]{3,}\.?\s+)(?:[^\W\d_]{1,}\.?\s+)?[^\W\d_'-]{4,}", name.strip())
        if len(person(name) or '') < 3 and not clear or RE_NOBODY1260.search(_plain(name)): continue
        flat = [''.join(_k(q[0]) for q in rows), ''.join(_k(q[0]) for q in sorted(rows, key=lambda q: (q[2] // 200, q[3])))]
        if any(_near(_k(w), f) >= (0.75 if len(w) > 4 else 0.7) for n in ours for w in fold(n).split() if len(w) >= 3 for f in flat) or any(_near(_k(w), _k(name)) >= 0.8 for n in b.get('a') or [] for w in fold(n).split() if len(w) >= 3): return None
        return name
    return None


def names_reader3550(data, m, cur=None):
    """F3550 ('Merle. Das Steinerne Licht': no reader in the book, 'gelesen von Nina Petri und Katharina Thalbach' on its own small cover, and the shop's 'Simon Jäger liest' took its place): the reader this picture names when the
    book has none, unless he stands on the present cover, too (cur). The author reading himself is no other reader. -> his name as it was read, or None"""
    _bind(); b = {**book_of(m, '', True), 'n': ['Zzyzx Qqvwxj']}; w = reader1260((lettering(data) or {}).get('x'), b)  # a name nothing resembles: whoever stands there is told
    if not w or not cur: return w
    flat = _k(''.join(r[0] for r in (lettering(cur) or {}).get('x') or []))
    return None if any(_near(_k(q), flat) >= 0.8 for q in fold(w).split() if len(q) >= 5) else w


def partly3552(data, m):
    """F3552: some of the title can be read on it."""
    _bind(); r = lettering(data); return bool(r) and not nameless(r['x'], book_of(m, '', False))


def judge(x, b, others=(), titles=()):
    """-> (code, what tells it) or None. b: {'t', 'sub', 'a', 's': [(name, number)], 'n', 'lang', 'pub', 'audio': bool}"""
    T = Text(x, b.get('a') or [])
    if not T.x: return None
    own = _plain(f"{b['t']} {b.get('sub') or ''}")
    for r in T.sure:
        if RE_PROGRAM.search(_plain(r[0])) and not RE_PROGRAM.search(own): return 'program', r[0]
    if (m := RE_PROOF.search(T.flat)) : return 'proof', m.group(0)
    if (m := RE_PREVIEW1462.search(T.plain)) and 'sneakpreview' not in own and not RE_INSIDE1462.search(T.flat): return 'proof', m.group(0).strip('|').replace('|', ' ')
    if (m := RE_STAGE.search(T.flat)) and not RE_STAGE.search(own):
        by = T.flat[m.end():]; ours = [w for a in b.get('a') or [] for w in fold(a).split() if len(w) >= 3]
        if not m.group(0).startswith('basedon') or any(0 <= by.find(w) <= 2 for w in ours): return 'adaptation', m.group(0)  # 'based on a story by Haden Blackman': a novel to a game
    if not b.get('audio') and (m := next((r for r in T.sure if RE_FILM.search(_plain(r[0]))), None)) and (ours := [_k(w) for a in b.get('a') or [] for w in fold(a).split() if len(w) >= 3]) and max(_near(w, _k(T.flat)) for w in ours) < 0.7:
        return 'adaptation', f'a film poster: {m[0]}'  # F1221: 'RED CLARK PRESENTS / GRAY MATTER' without our author; with him it may be the novel to the film
    if not b.get('audio') and (m := re.search(r'adaptedby', T.flat)) and 'adaptedby' not in own: return 'adaptation', m.group(0)  # F2561 ('La Belle Sauvage': the book of the stage play, 'adapted by Bryony Lavery')
    if not b.get('audio') and 'copyrightedmaterial' in T.flat: return 'cut', "Amazon's 'Copyrighted Material' on it"  # F2561 ('One Second After': in the corner, larger than imprint1690 knows it)
    if (m := RE_YOUNG1691.search(T.flat)) and not RE_YOUNG1691.search(own): return 'adaptation', m.group(0)
    if (m := RE_SCHOOL2363.search(T.flat)) and not RE_SCHOOL2363.search(own): return 'adaptation', m.group(0)
    if not re.search(r'foryoung(?:er)?(?:people|readers)', own) and any(re.fullmatch(r'foryoung(?:er)?(?:people|readers)', _plain(r[0])) for r in T.sure): return 'adaptation', 'for young people'  # F2292 ('The Third Chimpanzee'): a line of its own, no praise
    if w := manga1692(T, own): return 'adaptation', f'a manga: {w}'
    if w := shop1560(T, own) or parts1693(T): return 'shop', w
    if m := re.search(r'animprintof|isbn.*(?:newyork\d{5}|copyright|allrightsreserved)|(?:newyork\d{5}|copyright|allrightsreserved).*isbn', T.flat): return 'page', m.group(0)
    if not b.get('audio') and T.tall <= BLANK_TALL and (m := RE_BLANK.search(T.flat)): return 'page', m.group(0)
    if not b.get('audio') and (w := magazine2272(T, content(b['t']))): return 'other book', f'a magazine: {w}'
    if w := cut1231(T, b): return 'cut', w
    if w := foreign(T, b, titles): return 'foreign', w
    if w := other_book(T, b, others) or title1562(T, b, others): return 'other book', w
    if not b.get('audio') and (m := RE_READ.search(T.plain) or RE_AUDIO.search(T.flat)) and not RE_READ.search(own) and not RE_AUDIO.search(own): return 'audio', m.group(0)
    if w := reader1260(x, b): return 'reader', w
    if w := label1561(T, own): return 'label', w
    if not b.get('audio') and (w := stranger2273(T, b)): return 'stranger', w
    return None


def nameless(x, b):
    """The lettering is read well, but no word of the title is on it, not even roughly ('Drobna Laskavost' for 'Small Favor')."""
    T = Text(x, b.get('a') or []); own = [w for w in content(b['t']) if len(w) >= 4]
    big = [r for r in T.sure if r[1] >= 90 and r not in T.praise and not T._name(r, [_k(w) for n in b.get('a') or [] for w in fold(n).split() if len(w) >= 3])]
    series = [w for n, _ in b.get('s') or [] for w in content(n)]
    return bool(own) and sum(len(_k(r[0])) for r in big) >= 8 and max(r[4] for r in big) >= 40 and not any(T.near(w) >= 0.7 for w in own) and not any(T.stands(w) for w in series)


# ---- F1182: refused pictures
REFUSED = 'cover_refused.json'
LISTED = 'on the list of refused covers (F1182)'
SAME_DESIGN = ('MARK', 'TECH', 'PROOF', 'PHOTO', 'BARS', 'LABEL', 'FRAME', 'STRIP', 'LINE', 'GREY')  # the right cover, a bad picture of it: the same design in a better picture is welcome
A = E = None


def _bind():
    """A cover step outside a run that called begin() (one book, a test): the modules are known all the same."""
    global A, E
    if E is None: E = __import__('ebook_meta')
    if A is None: A = getattr(E, 'A', None) or __import__('abs_ratings')


def md5(data): return hashlib.md5(data).hexdigest()[:16]


def scope(title, authors, lang):
    """The book an entry is about, as a hash: the picture of 'Half the World' is only wrong on 'Half a King'."""
    a = next(iter(authors or []), ''); a = ' '.join(reversed(a.split(', ', 1))) if ', ' in a else a
    return hashlib.sha1(f"{fold(title)}|{(fold(a).split() or [''])[-1]}|{str(lang or '').lower()[:2]}".encode()).hexdigest()[:12]


_REFUSED = {'d': None}


def refused_list():
    """[{'f': fingerprint of the file, 'd': fingerprint of the picture, 'n': how near, 'c': code, 'b': book, 'h': height}] of the program's list and yours."""
    if _REFUSED['d'] is None:
        out = []
        for p in (os.path.join(os.path.dirname(os.path.abspath(__file__)), REFUSED), os.path.join(A.SCRIPT_DIR, REFUSED) if A else ''):
            try:
                with open(p, encoding='utf-8') as f: d = json.load(f)
                for e in d.get('refused') or [] if isinstance(d, dict) else []:
                    if isinstance(e, dict) and e.get('c') and (e.get('f') or e.get('d')): out.append({**e, 'd': int(e['d'], 16) if e.get('d') else None})
            except FileNotFoundError: pass
            except (OSError, ValueError, TypeError) as x: logging.warning(f"   🖼️ {p} cannot be read ({type(x).__name__}: {x}) - its refused covers are not known in this run")
        _REFUSED['d'] = out
    return _REFUSED['d']


def refused(data, books):
    """The picture is on the list, for one of these books (scopes) or everywhere -> its code or None."""
    f, h = md5(data), None
    for e in refused_list():
        if e.get('b') and e['b'] not in books: continue
        if e.get('f') == f: return e['c']
        if e['d'] is None or not e.get('n'): continue
        h = h or (E.dhash763(data) if E else None, (E.image_size742(data) or (0, 0))[1] if E else 0)
        if h[0] is None or bin(h[0] ^ e['d']).count('1') > e['n']: continue
        if e['c'] in SAME_DESIGN and h[1] > 1.15 * (e.get('h') or 0): continue  # a clearly larger picture of the same design; an entry with h 99999 is meant in every size ('Effi Briest': a photo of the printed book, Amazon has it with 1000 px)
        return e['c']
    return None


def cut2367(data, m):
    """The part of this very picture that is the cover, as somebody has seen it ('cut' of its entry in the list, thousandths: left, top, right, bottom) -> box or None."""
    _bind(); b = book_of(m, '', True); own = scope(b['t'], b['a'], b['lang']); f = md5(data)
    return next((e['cut'] for e in refused_list() if e.get('f') == f and e.get('b') in (None, own) and isinstance(e.get('cut'), list) and len(e['cut']) == 4 and all(isinstance(v, int) and 0 <= v <= 1000 for v in e['cut']) and e['cut'][0] < e['cut'][2] and e['cut'][1] < e['cut'][3]), None)


def names2367(data, m):
    """One of our readers stands on the picture by his surname (4 letters or more)."""
    _bind(); b = book_of(m, '', True); r = lettering(data); au = {w for n in b['a'] for w in fold(n).split()}
    t = ' '.join(fold(q[0]) for q in (r or {}).get('x') or [] if q[1] >= 60)
    return any(len(w) >= 4 and w not in au and re.search(rf'\b{re.escape(w)}\b', t) for n in b['n'] for w in fold(n).split()[-1:])


# ---- the works of the authors, the kept letterings
STORE = 'cover_text.json'
RULES = 12  # 12: F2561. 11: F2366 - F2368. 10: F2363. 9: F2272, F2273. 8: F1930. 7: F1690 - F1695. a new number: every kept lettering is judged once more (nothing is read again). 4: F1462, else 'Reckless', looked at on the day it came, is never judged again. 5: F1560 - F1562. 6: F1586
RULES_AUDIO = -7  # -7 since F2561 (e-books only: `judge` asks RE_READ of them alone). -6 since F2366 (e-books only). -5 since F2363 (no audiobook cover in the stock has such a line). 9 - 4 = 5: F2278, the audiobooks are judged once more (nothing is read again). -4 since F1930 (e-books only). -3 since F1690 (two audiobook covers have the imprint: 'Lord Hornblower', 'Mortalis', both on the refused list). -2 since F1586 (a label for e-books); -1 since F1560 (5 - 1 = 4: all 4,922 audiobook letterings were judged by the new rules, none is hit; they are not looked at again). added to it for the audiobooks: a new rule only for them (F1260) does not send 5,264 e-books through the look again; 0 since F1462 (3 + 1 = 4 + 0: no audiobook has that sticker, they are not looked at again). Next rule for all: only RULES + 1
_S = {'d': None, 'works': {}, 'own': {}, 'new': 0, 'said': False, 'read': 0, 'gone': set(), 'seen': set()}


def _person(n):
    n = str(n or ''); n = ' '.join(reversed(n.split(', ', 1))) if ', ' in n else n
    w = fold(re.sub(r'(?<=\w)\.(?=\w)', '. ', n)).split(); return (w[-1], w[0][0]) if w else None


def store():
    if _S['d'] is None:
        d = A.rw_json(os.path.join(A.SCRIPT_DIR, STORE)) if A else None
        _S['d'] = d if isinstance(d, dict) and isinstance(d.get('x'), dict) and isinstance(d.get('i'), dict) else {'x': {}, 'i': {}}
        for h, e in list(_S['d']['x'].items()):  # a lettering is kept as one string: the file has a line per picture, not twenty per word
            try: e['x'] = json.loads(e['x']) if isinstance(e['x'], str) else e['x']
            except (TypeError, KeyError, ValueError): _S['d']['x'].pop(h)  # read again
    return _S['d']


def save(dry=False):
    """What this process has read and judged goes onto the file as it is now: another run or the web UI may have written meanwhile."""
    if not _S['new'] or dry or not A or A.DRY_RUN: return
    p = os.path.join(A.SCRIPT_DIR, STORE); d = A.rw_json(p); d = d if isinstance(d, dict) else {}; gone, seen, s = _S['gone'], _S['seen'], store()
    x = {h: e for h, e in (d.get('x') if isinstance(d.get('x'), dict) else {}).items() if h not in s['x'] and h not in gone}
    x.update({h: {**e, 'x': json.dumps(e['x'], ensure_ascii=False, separators=(',', ':'))} for h, e in s['x'].items()})
    i = {k: v for k, v in (d.get('i') if isinstance(d.get('i'), dict) else {}).items() if k not in gone}
    i = {**s['i'], **i, **{k: s['i'][k] for k in seen if k in s['i']}}
    A.rw_json(p, {'x': x, 'i': i, **{k: s[k] for k in ('n', 'f_stock', 'f_new', 'cvq') if s.get(k)}}); _S['new'] = 0


def begin(mod, em, rows=()):
    """Before a step that looks at covers. rows: [(library, item)] of every library: the authors' works."""
    global A, E
    A, E = mod, em
    if rows:
        w, mine, first = {}, {}, {}
        def add(authors, title, hid, own=False):
            t = re.sub(r'\s*[(\[].*?[)\]]', '', str(title or '')).strip()
            if own and t: mine.setdefault(t, set()).add(hid)
            for a in authors:
                if t and (p := _person(a)): w.setdefault(p, {}).setdefault(t, set()).add(hid)
        for l, i in rows:
            m = (i.get('media') or {}).get('metadata') or {}; add(E.author_list732(m.get('authorName')), m.get('title'), str((A.HC_CACHE.get(f"{l}_{i.get('id')}") or {}).get('id') or ''), own=True)
            for n in {*E.author_list732(m.get('authorName')), *str(m.get('narratorName') or '').split(', ')}:  # F1260
                if len(p := fold(n).split()) > 1 and len(p[0]) >= 3 and p[0] not in STOP and p[0] not in GENERIC: first.setdefault(p[0], set()).add(n)
        try:  # titles Hardcover has answered for other books of these authors (F871)
            import zlib
            if not E._KEEP855['path']: E.open_answers855()
            for k, (_, v) in (E.answers1044() if E._KEEP855['path'] else {}).items():
                if k.startswith('aut871:') and (b := json.loads(zlib.decompress(v)).get('b')): add(b[1], b[0], k.rsplit(':', 1)[1])
        except Exception as e: logging.info(f"   🖼️ Titles of other works: Hardcover's kept answers could not be read ({type(e).__name__}: {e})")
        n_ = {}  # F2361: publishers' ISBN blocks: seven digits that three books of ours or more have; 979-8 is Amazon's for everybody
        for l, i in rows:
            if (q := re.sub(r'\D', '', str(((i.get('media') or {}).get('metadata') or {}).get('isbn') or ''))) and len(q) == 13 and not q.startswith('9798'): n_.setdefault(q[:7], set()).add(q)
        _S['houses'] = {k for k, v in n_.items() if len(v) >= 3}
        _S['works'], _S['own'], _S['first'] = w, mine, {k for k, v in first.items() if len(v) > 1}; _S['given'] = set(first)
        live = {i.get('id') for _, i in rows}; gone = [k for k in store()['i'] if k not in live]
        if len(gone) <= max(20, len(store()['i']) // 50):  # books that are gone; many at once = a library did not answer or was not asked: they would all be looked at again
            for k in gone: store()['i'].pop(k); _S['gone'].add(k)


def houses(): return _S.get('houses') or set()


RE_FILM2362 = re.compile(r'majormotionpicture|majorfilm|(?:now|soon)a(?:major|hit|new)?(?:tv|television|netflix|film|movie|series)|netflix|(?:original|tv|television|hbo|hit|streaming)series|appletv|primevideo|amazonoriginal|streamingnow|streamon(?:apple|tv|netflix|prime|hbo|hulu|disney|max|a|h)|watchon.{0,2}(?:apple|tv|netflix|prime|hbo|hulu|disney|max)|movietiein|(?:buch|roman|vorlage)zum(?:film|kinofilm)|zurserie|jetztimkino|derkinofilm|verfilmt')


def tie_in2362(data, cur):
    """F2362: the edition to a film or a series, when the present cover is none."""
    film = lambda d: bool((r := lettering(d) if d else None) and RE_FILM2362.search(Text(r['x']).flat)); return film(data) and not film(cur)


FURTHER = {'stock': 60, 'new': 100}  # F2362: e-books with a small cover that ask the further sources, per day (at most 13 requests each). 60: about 3 of 4 below 500 px find something, the brake (F922) holds the whole rule from 100 covers a day


def same_words2569(a, c):
    """F2569 ('The Books of Earthsea', 1733 x 2600: the drawn title is read 'THeBos | ARTHSEA' there and 'TueBoos | ARTHSEA' on the small copy, so ours stood on the one alone and the large one was 'another volume'): line by line the same lettering
    on both pictures; a line both were read well on nearly letter for letter, another roughly."""
    import difflib
    x, y = ([(_k(q[0]), q[1]) for q in sorted((r or {}).get('x') or [], key=lambda q: (q[3], q[2])) if q[1] >= 65 and len(_k(q[0])) >= 3] for r in (a, c))
    like = [(difflib.SequenceMatcher(None, p[0], q[0], False).ratio(), min(p[1], q[1]), len(p[0])) for p, q in zip(x, y)]
    return len(x) == len(y) >= 2 and all(r >= (0.85 if s >= 85 else 0.6) for r, s, _ in like) and any(r >= 0.9 and n >= 6 for r, _, n in like)


def sibling2362(data, cur, m, hid=''):
    """Review of F2362: another volume in the same design is no larger copy of ours ('Valiant' / 'Fearless', 'Settlement Stone' 2 / 3, 'The Green Sea' / 'Das Grüne Meer'; likeness does not tell them apart: 196 pairs in the library, 166 passed the
    gate). Refused: our title is read on the present cover and not on the offer; the title of another work of the author stands on the offer, ours does not, and not on the present one either; another number stands on it. 94 of the 166 (most of the others differ only by a number: `E.same_volume2362`); of 51 true
    larger copies none. -> why or ''"""
    _bind(); a, c = lettering(data), lettering(cur); b = book_of(m, hid, False)
    if a is None and shut(): return 'its lettering cannot be read now'  # F2364
    if not a or not a['x']: return ''
    if not titled(a, b) and not same_words2569(a, c):
        if titled(c, b): return 'our title is not on it'
        mine = {_k(w) for v in (b['t'], b['sub'], *(n for n, _ in b['s']), *b['a']) for w in content(v)}
        for t in works(b['a'], hid, b['t']):
            if _S['own'].get(t) is not None and any(len(w) >= 4 and _k(w) not in mine for w in content(t)) and titled(a, {**b, 't': t}) and not titled(c, {**b, 't': t}): return f"the title of '{t}' is on it"
    ours = {int(n) for v in (b['t'], b['sub'], *(f"{n} {q or ''}" for n, q in b['s'])) for n in re.findall(r'\d+', str(v or ''))}
    read = lambda r: {int(n) for q in (r or {'x': []})['x'] if q[1] >= 90 for n in re.findall(r'(?<![\d.,/#])0?(\d{1,2})(?![\d.,/%])(?!st|nd|rd|th)', str(q[0]))}; on = read(a)
    return f'the number {min(w)} is on it' if ours and not on & ours and (w := on - read(c)) else ''


def unread(): return _READER.get('mute', 0)  # F2364: pictures of this run that could not be read because the reader did not run


def further(kind, count=True):
    """One more book may ask -> True, counted."""
    s = store(); day = time.strftime('%Y-%m-%d'); k = 'f_' + kind; got = s.get(k) or [day, 0]; n = got[1] if got[0] == day else 0
    if n >= FURTHER[kind]: return False
    if not count: return True
    s[k] = [day, n + 1]; _S['new'] += 1; return True


def works(authors, hid, title=''):
    """The titles of the authors' other works: neither the same Hardcover book nor the same title."""
    t0 = fold(title); w = [_S['works'].get(p, {}) for p in dict.fromkeys(_person(a) for a in authors or [])]
    ids = {str(hid or '')} | {x for d in w for t, h in d.items() if fold(t) == t0 for x in h}; ids.discard('')
    return [t for d in w for t, h in d.items() if fold(t) != t0 and not ids & h]


def certain(authors, hid, title):
    """works(), but only what stands in the library as a book of its own with another Hardcover id. For titles that contain ours: 'Return of the Thief' is a second work,
    'Tom Clancy Power and Empire' or 'Humble Pi: A Comedy of Maths Errors' only a longer name of the same one."""
    if not str(hid or '') and not any(fold(t) == fold(title) and h - {''} for a in authors or [] for t, h in _S['works'].get(_person(a), {}).items()): return set()
    return {t for t in works(authors, hid, title) if _S['own'].get(t, set()) - {''}}


def another_work(name, title, authors, hid, series=()):
    """F1181: a shop's or an edition's title is that of another work: 'Return of the Thief' for 'The Thief', 'The Remaining: Aftermath' for 'The Remaining'."""
    n = fold(re.sub(r'\s*[(\[].*?[)\]]', '', str(name or ''))); own = fold(title)
    if not n or n == own: return None
    tail = fold(str(name).split(':', 1)[1]) if ':' in str(name) else ''; sure = certain(authors, hid, title)
    for w in works(authors, hid, title):
        f = fold(w)
        if f' {own} ' in f' {f} ' and w not in sure: continue  # a longer name of the same work
        if len(f) >= 4 and f not in own and (f == n or tail and (f == tail or fold(w.split(':', 1)[-1]) == tail)): return w
    return None


# ---- F1180: one picture
def lettering(data, im=None):
    """{'x': lettering, 'm': pirate mark, 'p': drawn by a program} of a picture, read once. None when it cannot be read here."""
    h = md5(data); s = store()['x']; day = int(time.time() // 86400)
    if h in s and not (s[h].get('c') and day - s[h]['c'] >= 30):
        e = s[h]; e['t'] = day
        if e.get('g') != SHAPES and not e.get('c') and (g := examine(data, im, True)):  # F1690: kept from before the shapes
            for k in SHAPE_KEYS: e.pop(k, None)
            e.update({k: v for k, v in g.items() if k == 'g' or k in SHAPE_KEYS}); _S['new'] += 1
        return e
    if im is None and E._img750(data) is None: return None
    r = examine(data, im)
    if r is None:
        if not _S['said']: _S['said'] = True; logging.info(f"   🖼️ The lettering of the covers is not read: {_READER['off'] or _READER.get('why') or _ENGINE.get('why')}")
        return None
    r['t'] = day
    if r.get('c'): r['c'] = day
    s[h] = r; _S['new'] += 1; _S['read'] += 1
    return r


def book_of(m, hid, audio):
    """The book as the judge wants it, from ABS' metadata (listing or full)."""
    au = [a.get('name') for a in m['authors'] if a.get('name')] if isinstance(m.get('authors'), list) else E.author_list732(m.get('authorName'))
    if isinstance(m.get('series'), list): se = [(x.get('name') or '', x.get('sequence')) for x in m['series']]
    else: se = A.split_series_name(m.get('seriesName') or '', None) if m.get('seriesName') else []
    na = m['narrators'] if isinstance(m.get('narrators'), list) else [n for n in re.split(r'\s*,\s*', str(m.get('narratorName') or '')) if n]
    return {'t': str(m.get('title') or ''), 'sub': m.get('subtitle'), 'a': au, 's': [(n, q) for n, q in se], 'n': na, 'lang': E.lang_of(m.get('language')), 'pub': m.get('publisher'), 'hid': str(hid or ''), 'audio': audio, **({'also': also} if audio and (also := official3562(m.get('asin'))) and A.narr_keys(na) & A.narr_keys(also) else {})}


CODE = {'other book': 'WRONG', 'adaptation': 'WRONG', 'program': 'DEFAULT', 'page': 'DEFAULT', 'foreign': 'LANGUAGE', 'audio': 'AUDIO', 'proof': 'PROOF', 'mark': 'MARK', 'cut': 'TECH', 'reader': 'READER', 'shop': 'REPRINT', 'label': 'LABEL', 'stranger': 'TECH'}


def verdict(data, b, im=None):
    """-> (code of ebook_cover_check.json, what tells it) or None: nothing speaks against the picture on this book."""
    if (c := refused(data, {own := scope(b['t'], b['a'], b['lang'])})) and not (c == 'AUDIO' and b['audio']):
        # only alike, and our title stands on it: the right volume in the design of the series, the English edition with the foreign one's picture. The lettering decides below
        if c not in ('WRONG', 'LANGUAGE') or any(e.get('f') == md5(data) and e.get('b') in (None, own) for e in refused_list()) or not (titled(l_ := lettering(data, im), b) or c == 'LANGUAGE' and worded1697(l_, b)): return c, LISTED
    r = lettering(data, im)
    if not r: return None
    if r.get('p'): return 'DEFAULT', 'drawn by a program'
    foreign_ = [e.get('title') or '' for e in ((getattr(E, '_EDS766', {}).get(int(b['hid'])) or {}).get('editions') or []) if isinstance(e, dict) and (l := E.lang_of((e.get('language') or {}).get('language'))) and l != b['lang']] if b.get('hid') else []
    v = judge(r['x'], {**b, 'sure': certain(b['a'], b['hid'], b['t'])}, works(b['a'], b['hid'], b['t']), foreign_)
    if v and v[0] == 'page' and b['audio']: v = None
    if v: return CODE[v[0]], f'{v[0]}: {v[1]}'
    if r.get('m') and not b['audio']: return 'MARK', "a pirate site's mark"
    if r.get('k'): return 'TECH', "Amazon's 'Copyrighted Material' on it"  # F1690
    if r.get('b'): return 'PHOTO', 'a printed book at an angle'  # F1694
    if r.get('s') and not b['audio']: return 'PHOTO', 'the scan of a printed copy (its edge stands at an angle)'  # F1930
    if b['audio']: return None
    if r.get('w'): return 'FRAME', 'white all round it'  # F1695: cut off, nothing is searched
    if r.get('sp'): return 'STRIP', 'the strip of the flap or spine at its side'  # F2366: the same cover without it, else cut off
    if r.get('ln'): return 'LINE', 'a thin light line at its edge'  # F2367: cut off
    return ('GREY', 'black and white: is there one in colour?') if r.get('gr') else None  # F2368


SURE_BITS = 10


def confirmed(data, m):
    """This very picture (any size) stands on the list of refused covers as another book's, for this book: somebody looked at it. Only then a cover is taken off without a better one; what
    the lettering tells only starts the search - a right cover judged wrong would leave the book without a picture."""
    _bind(); b = book_of(m, '', False); own = scope(b['t'], b['a'], b['lang']); f, h = md5(data), None
    for e in refused_list():
        if e['c'] != 'WRONG' or e.get('b') != own: continue
        if e.get('f') == f: return True
        if e['d'] is not None and (h := h or E.dhash763(data)) is not None and bin(h ^ e['d']).count('1') <= SURE_BITS and not titled(lettering(data), b): return True
    return False


def shows(data, m):
    """The title of the book can be read on the picture: all its longer words, letter for letter or nearly."""
    _bind(); return titled(lettering(data), book_of(m, '', False))


def signed1696(data, m):
    """F1696: the surname of an author can be read on the picture."""
    _bind(); b = book_of(m, '', False); r = lettering(data); T = Text(r['x']) if r else None
    return bool(T and any((w := fold(a).split()) and len(w[-1]) >= 3 and T.near(w[-1]) >= 0.8 for a in b['a']))


def readable3344(data, m):
    """F3344: title or author can be read on the picture: True / False. None: it was not read, the reading broke off, or there is nothing to look for: that decides nothing.
        False only when the lettering was read WELL: three clear words and more, and nothing doubtful beside them. Drawn or widely spaced letters are often not read at all ('Our Dark Duet', 'A Dance with Dragons', 'Quicksilver', the film edition of 'Dune': of eight pictures
        'without title' since 2026-12-21 seven had it in large letters)."""
    _bind(); b = book_of(m, '', False); r = lettering(data)
    if not r or r.get('c') or not [x for x in content(b['t']) if len(x) >= 3 or x.isdigit()] and not b['a']: return None
    if titled(r, b) or worded1697(r, b) or signed1696(data, m): return True
    x = [(len(_k(t)), c) for t, c, *_ in r['x'] if c >= 45 and _k(t)]; return False if sum(n >= 3 and c >= 90 for n, c in x) >= 3 and all(c >= 90 for _, c in x) else None


def mute3344(data, cur, m):
    """F3344 ('Ali', 1800 x 2220 with title and author, a little squat, gave way to the bare photo of 1400 x 2153): neither title nor author can be read on data, on the present picture they can. The same picture in another size is never meant: there only the reading differs."""
    return bool(data and cur) and data != cur and readable3344(data, m) is False and readable3344(cur, m) is True and not E.same_picture763(data, cur)


def titled(r, b):
    w = [x for x in content(b['t']) if len(x) >= 3 or x.isdigit()]
    return bool(r and w) and (T := Text(r['x'], b['a'])) is not None and all(T.near(x) >= 0.8 for x in w)


def worded1697(r, b):
    """Review of F1697 ('Mushoku Tensei 4': the English volume has the Japanese one's drawing; its drawn letters are read as 'eNsei', the 4 not at all): most of the title's longer words stand on the picture. Only to tell our edition from the same picture in another language."""
    w = [x for x in content(b['t']) if len(x) >= 4 and not x.isdigit()]
    return bool(r and len(w) > 1) and (T := Text(r['x'], b['a'])) is not None and sum(T.near(x) >= 0.8 for x in w) >= 0.6 * len(w)


def mostly2365(data, m):
    """F2365 ("Rutherford and Fry's Complete Guide to Absolutely Everything": EVERY / THING* in letters a hand high): a long title (four long words and more), most of it can be read."""
    _bind(); b = book_of(m, '', False); return sum(len(x) >= 4 and not x.isdigit() for x in content(b['t'])) >= 4 and worded1697(lettering(data), b)


def ours1697(data, cur, m):
    """The present picture has nothing of our title, the offered one has: our edition."""
    _bind(); b = book_of(m, '', False); a, c = lettering(data), lettering(cur); return (titled(a, b) or worded1697(a, b)) and bool(c) and not titled(c, b) and not worded1697(c, b)


def other_volume2366(data, cur, m, hid):
    """F2366, F2368: a picture that looks like the present one may be the next volume in the design of the series: our title can be read on the present one and not on this, or another book of the author's in the library is named on this alone."""
    _bind(); b = book_of(m, hid, False); d, c = lettering(data), lettering(cur)
    return bool(sibling2362(data, cur, m, hid)) or not titled(d, b) and not same_words2569(d, c) and (titled(c, b) or any(titled(d, {**b, 't': t}) and not titled(c, {**b, 't': t}) for t in certain(b['a'], b['hid'], b['t'])))


def gate(m, hid, bad, audio=False, strict=True, readers=None):
    """F1181: bad(picture) of a search, and the picture's lettering must fit the book. strict: lettering that is read well and has nothing of the title is no proof of
    another book, but such an offer is not taken either. readers: takes the pictures refused only because they name another reader (F1260: for a book that has no cover at all)."""
    _bind(); b = book_of(m, hid, audio)
    def no(data):
        if bad(data): return True
        try:
            v = verdict(data, b)
            if v and v[0] not in CUT2366 and v[0] != 'GREY':  # F1695, F2366: taken, what is too much is cut off; F2368: most of those offered are designed so
                if v[0] == 'READER' and readers is not None: readers.append(data)
                if v[0] == 'TECH' and 'Copyrighted Material' in v[1] and not audio: _S.setdefault('tech3275', []).append(data)  # F3275: the right cover with Amazon's line on it: better than a drawn page
                logging.info(f"   🖼️ '{b['t']}': a cover offered is not taken ({v[1]})"); return True
            r = lettering(data) if strict else None
            if r and nameless(r['x'], b): logging.info(f"   🖼️ '{b['t']}': a cover offered is not taken (the title is not on it)"); return True
        except Exception as e: logging.warning(f"   🖼️ '{b['t']}': a cover offered could not be judged ({type(e).__name__}: {e})")
        return False
    return no


# ---- F1180: the stock and the new books
SECONDS = 25  # per run and kind of library
SECONDS_NIGHT = 300  # F1301: at night (02:00 - 05:00) nobody waits for the run; by day a new rule or picture list needs a dozen runs until every cover was judged again


def night1301(t):
    """F1301, review: may a run over the library go on after its SECONDS? Until 05:00 and as long as no import waits (asked like the text check, every 30 s: a new book is only taken when this run is over).
    t = [time, answer] of the last look."""
    if not 2 <= time.localtime().tm_hour < 5: return False
    import ebook_content, types
    try: return not ebook_content.Check.waiting(types.SimpleNamespace(A=A, asked_=t))
    except Exception: return False


UNREAD = '|unread'


def look(rows, listed, state=None, audio=False, dry=False, only=(), skip=lambda k, i: False, seconds=None):
    """The covers that have not been judged yet (new book, new picture, new rules), the likely ones first. A bad one goes on the list -> {key: entry}. listed: the list (is changed)."""
    t0, s, out, n, now = time.monotonic(), store(), {}, 0, int(time.time()); limit = SECONDS if seconds is None else seconds; asked = [0, False]; ls_ = _list_sig()
    sig = lambda i: f"{i.get('updatedAt')}|{(i.get('media') or {}).get('coverPath')}|{RULES + (RULES_AUDIO if audio else 0)}{'' if audio else again2915(((i.get('media') or {}).get('metadata') or {}).get('title'))}|{ls_}"
    books = {e['b'] for e in refused_list() if e.get('b')}
    def first(x):
        m = (x[1].get('media') or {}).get('metadata') or {}
        return scope(m.get('title'), E.author_list732(m.get('authorName')), E.lang_of(m.get('language'))) not in books, bool(s['i'].get(x[1]['id'])), -float(x[1].get('addedAt') or 0)
    todo = [x for x in rows if x[1].get('id') and not x[1].get('isMissing') and E.shown_cover857(x[1].get('media')) and (s['i'].get(x[1]['id']) or [''])[0] != sig(x[1]) and not skip(*x)]
    if any((s['i'].get(x[1]['id']) or [''])[0] == sig(x[1]) + UNREAD for x in todo) and not able(): todo = [x for x in todo if (s['i'].get(x[1]['id']) or [''])[0] != sig(x[1]) + UNREAD]  # looked at without the reader: again when there is one
    # review of F1690: a changed list or rule looks at every cover again; the 200 or so that lie in the book folders (hard disks) only between 02:00 and 06:00. New books and new pictures at once
    disk = lambda i: not str((i.get('media') or {}).get('coverPath') or '').startswith('/metadata/') and (o := (s['i'].get(i['id']) or [''])[0]).split('|')[:2] == sig(i).split('|')[:2]
    if seconds is None and not only and not 2 <= time.localtime().tm_hour < 6: todo = [x for x in todo if not disk(x[1])]
    # F3605 (owner 2027-01-01): a quick run looks at new books and new pictures; a stock cover that waits only because a rule or the list has changed is judged by the full run (at night up to SECONDS_NIGHT)
    if seconds is None and not only and getattr(A, 'QUICK_RUN', False): todo = [x for x in todo if (o := (s['i'].get(x[1]['id']) or [''])[0]).endswith(UNREAD) or o.split('|')[:2] != sig(x[1]).split('|')[:2]]
    writes = None; long = seconds is None and not only and not getattr(A, 'ONLY_ITEMS', None)   # the quick mode's run for new books does the e-book task, too (FOLLOW_UP_TASKS): the next import waits for it
    for lid, it in sorted(todo, key=first):
        if (d_ := time.monotonic() - t0) > limit and not (long and d_ <= SECONDS_NIGHT and night1301(asked)): break
        if {'lock_all', 'lock_cover'} & __import__('abs_series').expand_locks(A.item_tags(it)): continue
        key = f"{lid}_{it['id']}"
        try: data = E._abs_cover763(it['id'])
        except Exception: continue
        if not data: continue
        n += 1; v = one(key, it, data, listed, audio, state); known = md5(data) in s['x']
        if v:
            if writes is None: writes = E.cover_writes853()
            if it['id'] in writes[1] or it['id'] in writes[2] or A.cover_undone(key): v = None  # you undid it or chose it yourself
        if v: out[key] = v; listed[key] = v; logging.info(f"   🖼️ '{it['media']['metadata'].get('title')}': cover {v['code']} ({v['why']}) - a better one is searched")
        s['i'][it['id']] = [sig(it) + ('' if known else UNREAD), md5(data)]; _S['new'] += 1; _S['seen'].add(it['id'])
    if not only and len(rows) > 50:  # what is gone, and letterings nobody has asked for in 60 days
        for k in [k for k, e in s['x'].items() if now // 86400 - (e.get('t') or 0) > 60 and k not in {v[1] for v in s['i'].values()}]: s['x'].pop(k); _S['gone'].add(k); _S['new'] += 1
    if n: logging.info(f"   🖼️ Lettering on the covers: {n} looked at, {_S['read']} of them read for the first time, {len(out)} bad, {len(todo) - n} more wait ({time.monotonic() - t0:.0f} s)")
    _S['read'] = 0; save(dry)
    return out


def letters3545(mod, em, rows, seconds=60):
    """F3545: only READS the lettering of the new books' covers, before the rules for the titles ask what the cover says; judged later, with the final title (look: the first field of 'i' is empty = not judged). Each picture once. -> how many"""
    global A, E
    if not rows or mod.DRY_RUN or mod.recorder.RECORD_DIR or mod.recorder.REPLAY_DIR: return 0
    A, E = mod, em; t0, n = time.monotonic(), 0
    try:
        for _, it in rows:
            if time.monotonic() - t0 > seconds: break
            if it['id'] in store()['i'] or it.get('isMissing') or not E.shown_cover857(it.get('media')): continue
            if n == 0 and not able(True): break
            try: data = E._abs_cover763(it['id'])
            except Exception: continue
            if data and lettering(data) is not None: store()['i'][it['id']] = ['', md5(data)]; _S['new'] += 1; _S['seen'].add(it['id']); n += 1
        save()
    except Exception as e: logging.warning(f"   🖼️ Lettering of the new covers not read ({type(e).__name__}: {e})")
    return n


def _list_sig(): return hashlib.md5(json.dumps([[e.get('f'), e.get('c'), e.get('b')] for e in refused_list()]).encode()).hexdigest()[:6]


RE_SOUND2279 = re.compile(r'(?<!well)(?<![bdp])(?<!th)read\|?[be8h]y|[mn]?rr?ated\|?by|narrat(?:or|ion)|perf.r..d\|?by|unabridged|audible|audiobook|livereading|gelesen|gesprochenvon|lesungmit|autorenlesung|ungekurzt|h(?:o|oe)rbuch|h(?:o|oe)rverlag|\|liest|liest\|'
                          r'|audiocassette|fullcast|audioworks|recordedbooks|tantor|blackstonepub|podiumaudio|brillianceaudio|graphicaudio|[a-z]{3}audio(?:\||$)|\|audio\||compactdisc')


def sound2279(data, m, narr=()):
    """F2279 (14 e-books showed the audiobook's picture between blurred bars, 12 of them with 'read by', 'live reading' or a badge): does the picture say that it is an audiobook's - reader, publisher, 'unabridged'? narr: the readers
    of the audiobook it comes from; an author who reads his own book is no sign. -> what tells it, '' = nothing, None = it could not be read here (then it is not used either)."""
    _bind(); r = lettering(data)
    if r is None: return None
    b = book_of(m, '', False); own = _k(f"{b['t']} {b['sub'] or ''}"); T = Text(r['x'], b['a']); flat = '|' + T.plain + '|'
    if (h := RE_SOUND2279.search(flat)) and not RE_SOUND2279.search('|' + _plain(f"{b['t']} {b['sub'] or ''}") + '|'): return h.group(0).strip('|')
    au = {w for n in b['a'] for w in fold(n).split()}
    for n in narr:
        w = [q for q in fold(n).split() if len(q) >= 3]
        if len(w) > 1 and not set(w) & au and _k(w[-1]) not in own and any(_near(_k(w[0] + w[-1]), _k(q[0])) >= 0.85 for q in T.x): return n
    return ''


def one(key, it, data, listed, audio, state=None):
    """The entry for the list, or None: nothing wrong, or it stands there already."""
    ent = listed.get(key)
    if ent and not ent.get('by'): return None  # somebody's own entry
    v = verdict(data, book_of(it['media']['metadata'], (A.HC_CACHE.get(key) or {}).get('id'), audio)); stop_ = len(((state or {}).get(it['id']) or {}).get('cv') or ()) > 2
    if not v and not audio and stop_ and (w := sound2279(data, it['media']['metadata'], E.readers2279(it))): v = 'AUDIO', f'audio: {w}'  # F2279: also what the lettering alone does not tell ('RRATEDBYNANCY', the reader's name)
    if not v and not audio and (im := E._img750(data)) is not None:
        if page2290(im): v = 'DEFAULT', 'page: a white page with a little print'
        elif frame1695(im): v = 'FRAME', 'white all round it'
    if not v or v[0] == 'AUDIO' and audio: return None
    if len(((state or {}).get(it['id']) or {}).get('cv') or ()) > 2 and v[0] != 'AUDIO' and v[1] != LISTED: return None  # F2279: not the one that names a reader. A stopgap of the tool's own, searched again anyway (F765): the audiobook's artwork, the volume a story stands in (F1174: 'Four Past Midnight' on 'The Library Policeman' - judged 'other book', it was taken off and set again)
    if ent and ent.get('h') == md5(data): return None
    if v[0] == 'READER':  # the cover may be right and OUR reader wrong: that must stay visible, on the list and in every line of the search
        md = it['media']; n = book_of(md['metadata'], '', audio)['n']
        v = v[0], f"{v[1]}, the book has {', '.join(n)}" + ('' if E.reader_proven1260(key, md['metadata'], n, md.get('duration')) else ' - not confirmed by Audible: ours may be the wrong one')
    return {'code': v[0], 'why': v[1], 'by': 'F1180', 'h': md5(data), 'ts': time.strftime('%Y-%m-%dT%H:%M:%S+00:00', time.gmtime())}


def at_book(key, it, m, data, listed, new, state=None):
    """In the search for one e-book: its entry of the list as it is now (m: the metadata of today). A new book is judged here, an entry about another picture is through."""
    _bind(); ent = listed.get(key)
    if answered(ent, data): listed.pop(key); ent = None
    if data and (new or ent and ent.get('by')) and not ent:
        try: ent = one(key, {**it, 'media': {**it['media'], 'metadata': m}}, data, listed, False, state)
        except Exception as e: logging.warning(f"   🖼️ '{m.get('title')}': the cover could not be judged ({type(e).__name__}: {e})")
        if ent: listed[key] = ent; logging.info(f"   🖼️ '{m.get('title')}': cover {ent['code']} ({ent['why']})")
    return ent


def answered(ent, data):
    """An entry of this file is about ONE picture: another one stands there now."""
    return bool(ent and ent.get('by') == 'F1180' and ent.get('h') and data and md5(data) != ent['h'] and not ent.get('was'))


# ---- how many of them are searched
PER_RUN, PER_DAY = 8, 36  # e-books of this list per full run / per day: each may ask Hardcover's editions once, Apple Books once and Amazon's pictures up to four times (~8 s)


def portion(due, urgent=(), room=None):
    """due: [key] of e-books whose entry this file made and whose search is due. urgent: another book's or a foreign cover: half of the places are theirs before all others (else hundreds of new 'eBook' labels go before a wrong
    cover that is due again), not more: they come back at once when Apple does not answer. -> those that wait for a later run.
    F1563: who was searched longest ago (or never) comes first. In the order of the ids those in front were due again after a day, or at once when Apple had not answered, and used the 36 of the day up: 'The Return of the
    King' (d7c950b3) and 'The Curious Incident of the Dog in the Night-Time' (db8d0da3), listed on 2026-12-23, had not been searched to the end once by the 25th.
    F2370 (2026-12-26: 142 of the 176 listed had never been searched, 'Exhalation' and 'White Fang' among them, for which six shops have a good cover; a list of new findings takes five days): twice as many as long as one was never
    searched. room: what the brake leaves (`cover_room2370`)."""
    s = store(); day = time.strftime('%Y-%m-%d'); o = s.get('n') or [day, 0]; n = o[1] if o[0] == day else 0; now = int(time.time())
    last = {k: t for k, t in (o[2] if len(o) > 2 and isinstance(o[2], dict) else {}).items() if now - t < 100 * 86400}; due = sorted(due, key=lambda k: last.get(k, 0))
    more = 2 if any(k not in last for k in due) else 1; take = max(0, min(PER_RUN * more, PER_DAY * more - n, *([] if room is None else [room]))); front = [k for k in due if k in urgent][:(take + 1) // 2]; due = front + [k for k in due if k not in front]
    if due[:take]: s['n'] = [day, n + len(due[:take]), {**last, **dict.fromkeys(due[:take], now)}]; _S['new'] += 1
    return set(due[take:])


if __name__ == '__main__' and '--reader' in sys.argv: serve()
