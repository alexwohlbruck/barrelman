"""Land cover rasters to seamless, simplified vector tiles.

Every step is local (reaches less than rim() pixels), so tiles built alone
meet exactly: shared borders are the same lattice nodes, moved the same way,
and arcs are simplified between fixed nodes in one canonical direction.
"""
import numpy as np
from numba import njit
from scipy import ndimage

SIDE = 1024          # raster pixels per tile, two per CSS pixel
MARGIN = 48
EXTENT = 4096
CLASSES = ["none", "forest", "scrub", "grass", "crop", "built", "bare", "ice", "wetland", "moss"]
NONE = 0
WATER = 10
REMAP = np.zeros(256, np.uint8)
for code, c in {10: 1, 20: 2, 30: 3, 40: 4, 50: 5, 60: 6, 70: 7, 80: WATER, 90: 8, 95: 8, 100: 9}.items():
    REMAP[code] = c

K5 = np.array([1, 4, 6, 4, 1], np.int32)

@njit(cache=True)
def vote(a, n, k):
    """Weighted majority of the neighbourhood; ties keep the pixel."""
    h, w = a.shape
    r = len(k) // 2
    out = a.copy()
    for y in range(r, h - r):
        for x in range(r, w - r):
            c = a[y, x]
            same = True
            for dy in (-r, r):
                for dx in (-r, 0, r):
                    if a[y + dy, x + dx] != c: same = False
            if same and a[y, x - r] == c and a[y, x + r] == c and a[y-1, x] == c and a[y+1, x] == c and a[y, x-1] == c and a[y, x+1] == c:
                continue
            s = np.zeros(n, np.int32)
            for j in range(-r, r + 1):
                for i in range(-r, r + 1):
                    s[a[y + j, x + i]] += k[j + r] * k[i + r]
            best = c
            for q in range(n):
                if s[q] > s[best]: best = q
            out[y, x] = best
    return out

@njit(cache=True)
def halve(a, n):
    """Half resolution by weighted vote over 4x4 pixels; `a` carries a 1 px rim."""
    h, w = (a.shape[0] - 2) // 2, (a.shape[1] - 2) // 2
    out = np.zeros((h, w), np.uint8)
    k = (1, 3, 3, 1)
    for y in range(h):
        for x in range(w):
            s = np.zeros(n, np.int32)
            for j in range(4):
                for i in range(4):
                    s[a[2 * y + j, 2 * x + i]] += k[j] * k[i]
            best = 0
            for q in range(1, n):
                if s[q] > s[best]: best = q
            out[y, x] = best
    return out

@njit(cache=True)
def components(a):
    h, w = a.shape
    lab = np.zeros((h, w), np.int32)
    size = [0]; edge = [False]
    stack = np.empty((h * w, 2), np.int32)
    n = 0
    for sy in range(h):
        for sx in range(w):
            if lab[sy, sx]: continue
            n += 1; c = a[sy, sx]; top = 1; stack[0, 0] = sy; stack[0, 1] = sx
            lab[sy, sx] = n; count = 0; e = False
            while top:
                top -= 1; y, x = stack[top]; count += 1
                if y == 0 or x == 0 or y == h - 1 or x == w - 1: e = True
                for dy, dx in ((0, 1), (1, 0), (0, -1), (-1, 0)):
                    v, u = y + dy, x + dx
                    if 0 <= v < h and 0 <= u < w and not lab[v, u] and a[v, u] == c:
                        lab[v, u] = n; stack[top, 0] = v; stack[top, 1] = u; top += 1
            size.append(count); edge.append(e)
    return lab, np.array(size), np.array(edge)

def sieve(a, least):
    lab, size, edge = components(a)
    small = ((size < least) & ~edge)[lab]
    if not small.any(): return a
    i = ndimage.distance_transform_edt(small, return_distances=False, return_indices=True)
    return a[tuple(i)]

def grow(a, reach):
    """Carry land under water so the drawn shore decides the edge."""
    wet = (a == WATER) | (a == NONE)
    if not wet.any(): return a
    if wet.all(): return np.zeros_like(a)
    d, i = ndimage.distance_transform_edt(wet, return_indices=True)
    out = a[tuple(i)]
    out[d > reach] = NONE
    return out

@njit(cache=True)
def nodes(a, rounds):
    """Lattice corners on class borders, relaxed along the borders."""
    h, w = a.shape
    H, W = h + 1, w + 1
    deg = np.zeros((H, W), np.uint8)   # bits: 1 east 2 south 4 west 8 north
    for y in range(1, h):
        for x in range(w):
            if a[y - 1, x] != a[y, x]:
                deg[y, x] |= 1; deg[y, x + 1] |= 4
    for y in range(h):
        for x in range(1, w):
            if a[y, x - 1] != a[y, x]:
                deg[y, x] |= 2; deg[y + 1, x] |= 8
    px = np.zeros((H, W)); py = np.zeros((H, W))
    ys, xs = np.nonzero(deg)
    for k in range(len(ys)):
        px[ys[k], xs[k]] = xs[k]; py[ys[k], xs[k]] = ys[k]
    nx = np.zeros(len(ys)); ny = np.zeros(len(ys))
    for _ in range(rounds):
        for k in range(len(ys)):
            y, x = ys[k], xs[k]; d = deg[y, x]; sx = 0.; sy = 0.; m = 0
            if d & 1: sx += px[y, x + 1]; sy += py[y, x + 1]; m += 1
            if d & 2: sx += px[y + 1, x]; sy += py[y + 1, x]; m += 1
            if d & 4: sx += px[y, x - 1]; sy += py[y, x - 1]; m += 1
            if d & 8: sx += px[y - 1, x]; sy += py[y - 1, x]; m += 1
            nx[k] = 0.5 * px[y, x] + 0.5 * sx / m; ny[k] = 0.5 * py[y, x] + 0.5 * sy / m
        for k in range(len(ys)):
            px[ys[k], xs[k]] = nx[k]; py[ys[k], xs[k]] = ny[k]
    return deg, px, py

@njit(cache=True)
def rings(a, lab):
    """Closed walks with their region on the right, as lattice corners."""
    h, w = a.shape
    H, W = h + 1, w + 1
    seen = np.zeros((H, W), np.uint8)
    DX = (1, 0, -1, 0); DY = (0, 1, 0, -1)
    def right(y, x, d):       # pixel right of the edge leaving (y, x) towards d
        if d == 0: return y, x
        if d == 1: return y, x - 1
        if d == 2: return y - 1, x - 1
        return y - 1, x
    def left(y, x, d):
        if d == 0: return y - 1, x
        if d == 1: return y, x
        if d == 2: return y, x - 1
        return y - 1, x - 1
    def at(p):
        return lab[p] if 0 <= p[0] < h and 0 <= p[1] < w else 0
    pts = []; start = [0]; own = []
    for sy in range(H):
        for sx in range(W):
            for sd in range(4):
                if seen[sy, sx] >> sd & 1: continue
                r = at(right(sy, sx, sd))
                if r == 0 or at(left(sy, sx, sd)) == r: continue
                y, x, d = sy, sx, sd
                while not (seen[y, x] >> d & 1):
                    seen[y, x] |= 1 << d
                    pts.append(y * W + x)
                    y += DY[d]; x += DX[d]
                    for t in (1, 0, 3):   # right first keeps regions 4-connected
                        e = (d + t) % 4
                        if at(right(y, x, e)) == r and at(left(y, x, e)) != r:
                            d = e; break
                start.append(len(pts)); own.append(r)
    return np.array(pts, np.int64), np.array(start, np.int64), np.array(own, np.int64)

@njit(cache=True)
def simplify(x, y, fixed, tol):
    """Douglas–Peucker between fixed points of a closed ring, each arc in one
    canonical direction so both of its sides drop the same points."""
    n = len(x)
    keep = fixed.copy()
    idx = np.nonzero(fixed)[0]
    if len(idx) == 0:
        b = 0
        for i in range(1, n):
            if x[i] < x[b] or (x[i] == x[b] and y[i] < y[b]): b = i
        keep[b] = True
        idx = np.array([b])
    if len(idx) == 1:
        # A second anchor: the farthest point, first in coordinate order.
        b = idx[0]; f = -1; best = -1.
        for i in range(n):
            q = (x[i] - x[b]) ** 2 + (y[i] - y[b]) ** 2
            if q > best + 1e-12 or (abs(q - best) <= 1e-12 and (x[i] < x[f] or (x[i] == x[f] and y[i] < y[f]))): best = q; f = i
        keep[f] = True
        idx = np.array([min(b, f), max(b, f)])
    t2 = tol * tol
    stack = np.empty((n + 4, 2), np.int64)
    for a in range(len(idx)):
        s = idx[a]; e = idx[(a + 1) % len(idx)]
        if e <= s: e += n
        top = 1; stack[0, 0] = s; stack[0, 1] = e
        while top:
            top -= 1; i, j = stack[top]
            if j - i < 2: continue
            p, q = i % n, j % n
            if x[p] > x[q] or (x[p] == x[q] and y[p] > y[q]): p, q = q, p
            vx = x[q] - x[p]; vy = y[q] - y[p]; L = vx * vx + vy * vy
            best = -1.; m = -1
            for k in range(i + 1, j):
                g = k % n
                wx = x[g] - x[p]; wy = y[g] - y[p]
                t = 0. if L == 0 else max(0., min(1., (wx * vx + wy * vy) / L))
                u = wx - t * vx; v = wy - t * vy; r = u * u + v * v
                if r > best + 1e-12 or (abs(r - best) <= 1e-12 and (x[g] < x[m % n] or (x[g] == x[m % n] and y[g] < y[m % n]))): best = r; m = k
            if best > t2:
                keep[m % n] = True
                stack[top, 0] = i; stack[top, 1] = m; top += 1
                stack[top, 0] = m; stack[top, 1] = j; top += 1
    return keep

@njit(cache=True)
def with_crossings(x, y, junction, lo, hi):
    """Insert the points where a ring crosses the tile's lines, fixed."""
    n = len(x)
    ox = []; oy = []; of = []
    for i in range(n):
        j = (i + 1) % n
        ox.append(x[i]); oy.append(y[i]); of.append(junction[i])
        a, b = i, j
        flip = x[a] > x[b] or (x[a] == x[b] and y[a] > y[b])
        if flip: a, b = b, a
        ts = []
        for line in (lo, hi):
            if (x[a] - line) * (x[b] - line) < 0: ts.append(((line - x[a]) / (x[b] - x[a]), 0, line))
            if (y[a] - line) * (y[b] - line) < 0: ts.append(((line - y[a]) / (y[b] - y[a]), 1, line))
        if len(ts) > 1: ts.sort()
        if flip: ts = ts[::-1]
        for t, axis, line in ts:
            cx = line if axis == 0 else x[a] + t * (x[b] - x[a])
            cy = line if axis == 1 else y[a] + t * (y[b] - y[a])
            ox.append(cx); oy.append(cy); of.append(True)
    return np.array(ox), np.array(oy), np.array(of)

@njit(cache=True)
def clip(x, y, lo, hi):
    """Sutherland–Hodgman against the tile square."""
    for side in range(4):
        n = len(x)
        if n == 0: break
        ox = []; oy = []
        for i in range(n):
            j = (i + 1) % n
            if side == 0: a, b = x[i] - lo, x[j] - lo
            elif side == 1: a, b = hi - x[i], hi - x[j]
            elif side == 2: a, b = y[i] - lo, y[j] - lo
            else: a, b = hi - y[i], hi - y[j]
            if a >= 0: ox.append(x[i]); oy.append(y[i])
            if (a > 0 and b < 0) or (a < 0 and b > 0):
                t = a / (a - b)
                cx = x[i] + t * (x[j] - x[i]); cy = y[i] + t * (y[j] - y[i])
                if side == 0: cx = lo
                elif side == 1: cx = hi
                elif side == 2: cy = lo
                else: cy = hi
                ox.append(cx); oy.append(cy)
        x = np.array(ox); y = np.array(oy)
    return x, y

@njit(cache=True)
def tidy(qx, qy):
    """Drop repeated points and spikes from a closed integer ring."""
    xs = [np.int64(0)][:0]; ys = [np.int64(0)][:0]
    for i in range(len(qx)):
        xs.append(qx[i]); ys.append(qy[i])
        while True:
            n = len(xs)
            if n >= 2 and xs[-1] == xs[-2] and ys[-1] == ys[-2]:
                xs.pop(); ys.pop(); continue
            if n >= 3:
                ax, ay = xs[-2] - xs[-3], ys[-2] - ys[-3]
                bx, by = xs[-1] - xs[-2], ys[-1] - ys[-2]
                if ax * by == ay * bx:
                    xs[-2] = xs[-1]; ys[-2] = ys[-1]; xs.pop(); ys.pop(); continue
            break
    while len(xs) >= 2 and xs[0] == xs[-1] and ys[0] == ys[-1]:
        xs.pop(); ys.pop()
    return np.array(xs, dtype=np.int64), np.array(ys, dtype=np.int64)

@njit(cache=True)
def area2(x, y):
    s = 0
    for i in range(len(x)):
        j = (i + 1) % len(x)
        s += x[i] * y[j] - x[j] * y[i]
    return s

@njit(cache=True)
def commands(x, y, cx, cy, out):
    """Append one ring's MVT command integers; returns the cursor."""
    out.append(9)
    for i in range(len(x)):
        if i == 1: out.append(((len(x) - 1) << 3) | 2)
        dx, dy = x[i] - cx, y[i] - cy
        out.append((dx << 1) ^ (dx >> 63)); out.append((dy << 1) ^ (dy >> 63))
        cx, cy = x[i], y[i]
    out.append(15)
    return cx, cy

@njit(cache=True)
def varints(v):
    out = np.empty(len(v) * 5, np.uint8); n = 0
    for i in range(len(v)):
        q = v[i]
        while q >= 128:
            out[n] = (q & 127) | 128; n += 1; q >>= 7
        out[n] = q; n += 1
    return out[:n]

@njit(cache=True)
def geometry(a, lab, deg, px, py, pts, start, own, tol, classes):
    """MVT commands per class for one tile window."""
    W = a.shape[1] + 1
    lo, hi = float(MARGIN), float(MARGIN + SIDE)
    scale = EXTENT / SIDE
    points = 0
    order = np.argsort(own, kind="mergesort")
    out = [[np.int64(0)][:0] for _ in range(classes)]
    cur = np.zeros((classes, 2), np.int64)
    k = 0
    while k < len(order):
        region = own[order[k]]; group = []
        cls = -1
        while k < len(order) and own[order[k]] == region:
            r = order[k]; k += 1
            ids = pts[start[r]:start[r + 1]]
            if cls < 0:
                d = ids[1] - ids[0]; y0, x0 = ids[0] // W, ids[0] % W
                if d == 1: cls = a[y0, x0]
                elif d == W: cls = a[y0, x0 - 1]
                elif d == -1: cls = a[y0 - 1, x0 - 1]
                else: cls = a[y0 - 1, x0]
            if cls == NONE: continue
            n = len(ids)
            x = np.empty(n); y = np.empty(n); j = np.zeros(n, np.bool_)
            inside = False
            for i in range(n):
                yy, xx = ids[i] // W, ids[i] % W
                d = deg[yy, xx]
                if d == 0: x[i] = xx; y[i] = yy        # the window's own rim
                else: x[i] = px[yy, xx]; y[i] = py[yy, xx]
                j[i] = d == 0 or ((d & 1) + (d >> 1 & 1) + (d >> 2 & 1) + (d >> 3 & 1)) > 2
                if d == 0 or (yy == 0 or xx == 0 or yy == W - 1 or xx == W - 1): j[i] = True
            if x.max() < lo or x.min() > hi or y.max() < lo or y.min() > hi: continue
            x, y, f = with_crossings(x, y, j, lo, hi)
            keep = simplify(x, y, f, tol)
            x, y = clip(x[keep], y[keep], lo, hi)
            if len(x) < 3: continue
            qx = np.empty(len(x), np.int64); qy = np.empty(len(x), np.int64)
            for i in range(len(x)):
                qx[i] = int(np.floor((x[i] - lo) * scale + 0.5)); qy[i] = int(np.floor((y[i] - lo) * scale + 0.5))
            qx, qy = tidy(qx, qy)
            if len(qx) < 3: continue
            s = area2(qx, qy)
            if s != 0: group.append((s, qx, qy))
        if cls <= 0 or len(group) == 0: continue
        # Exterior first: the walk keeps its region on the right, so with y
        # down the exterior is the positive ring.
        for want in (True, False):
            for s, qx, qy in group:
                if (s > 0) != want: continue
                points += len(qx)
                c = commands(qx, qy, cur[cls, 0], cur[cls, 1], out[cls])
                cur[cls, 0], cur[cls, 1] = c
    return out, points

def vi(n):
    b = bytearray()
    while n >= 128: b.append(n & 127 | 128); n >>= 7
    b.append(n); return bytes(b)
def field(n, data): return vi(n << 3 | 2) + vi(len(data)) + data

def layer(name, key, values, geoms):
    body = field(1, name.encode())
    for i, g in enumerate(geoms):
        body += field(2, field(2, vi(0) + vi(i)) + vi(3 << 3) + vi(3) + field(4, g))
    body += field(3, key.encode())
    for v in values: body += field(4, field(1, v.encode()))
    return field(3, body + vi(5 << 3) + vi(EXTENT) + vi(15 << 3) + vi(2))

def rim(least):
    """Pixels wanted around a tile: enough to see any speck that reaches it
    whole, so neighbouring tiles agree on which ones go."""
    return MARGIN + least + 16


def parts(a, least, tol, rounds, votes, classes):
    for _ in range(votes): a = vote(a, 16, K5)
    cut = slice(least + 16, -least - 16)
    a = np.ascontiguousarray(sieve(a, least)[cut, cut])
    lab, _, _ = components(a)
    deg, px, py = nodes(a, rounds)
    pts, start, own = rings(a, lab)
    out, points = geometry(a, lab, deg, px, py, pts, start, own, tol, classes)
    return [varints(np.array(g, np.int64)).tobytes() if len(g) else b"" for g in out], points

def build(win, least=40, tol=0.6, reach=24, rounds=4, votes=1, water=False):
    """`win`: classes over a tile and rim(least) pixels around it. MVT bytes, or None.
    With `water`, sea and lakes too, lying over the land that runs under them."""
    vals, geoms, points = [], [], 0
    a = grow(win, reach)
    m = rim(least)
    if a[m:-m, m:-m].any():
        out, points = parts(a, least, tol, rounds, votes, len(CLASSES))
        for c in range(1, len(CLASSES)):
            if out[c]: vals.append(CLASSES[c]); geoms.append(out[c])
    if water:
        wet = ((win == WATER) | (win == NONE)).astype(np.uint8)
        if wet[m:-m, m:-m].any():
            out, n = parts(wet, least, tol, rounds, votes, 2)
            if out[1]: vals.append("water"); geoms.append(out[1]); points += n
    if not vals: return None, 0
    return layer("land_cover", "class", vals, geoms), points
