"""The Spate mark: the word `spate` in white on a block that climbs in steps.

The block's top edge rises one step at a time over s, p, a and t, and drops
back at e. Its bottom edge is where the descender of the `p` ends. The icon is
the `s` alone on a square with the same steps.

Coordinates are font units with the baseline at 0 and y pointing down, unless a
function says otherwise.
"""
import io
import pathlib

import pathops
import uharfbuzz as hb
from fontTools.misc.transform import Transform
from fontTools.pens.boundsPen import BoundsPen
from fontTools.pens.svgPathPen import SVGPathPen
from fontTools.pens.transformPen import TransformPen
from fontTools.ttLib import TTFont
from fontTools.varLib import instancer

HERE = pathlib.Path(__file__).parent
TEXT_FONT = HERE / ".cache" / "AtkinsonHyperlegibleNext.ttf"
CODE_FONT = HERE / ".cache" / "AtkinsonHyperlegibleMono.ttf"

WEIGHT = 800
SIDE = 96  # block to the left of the s and to the right of the e
TOPS = (-580, -760, -940, -1120, -580)  # the block's top edge over each letter
ICON = 32  # the icon's canvas
ICON_BLOCK = ((0, 32), (0, 12), (10, 12), (10, 6), (20, 6), (20, 0), (32, 0), (32, 32))
ICON_S_BOX = (0, 14.5, 32, 15)  # x, y, width and height the icon's s is centered in

# ---------------------------------------------------------------- type

_instances = {}


def instance(weight, src=TEXT_FONT):
    if (src, weight) not in _instances:
        f = instancer.instantiateVariableFont(TTFont(src), {"wght": weight}, inplace=False)
        buf = io.BytesIO()
        f.save(buf)
        _instances[src, weight] = (f, buf.getvalue())
    return _instances[src, weight]


def shape(text, weight, tracking=0.0, src=TEXT_FONT):
    """Shape `text` with `tracking` in em between glyphs.

    Returns a list of (pathops.Path, ink bounds) per glyph, in run order. The
    bounds of a glyph with no ink, such as a space, are None."""
    font, raw = instance(weight, src)
    upem = font["head"].unitsPerEm
    hbfont = hb.Font(hb.Face(raw))
    hbfont.scale = (upem, upem)
    buf = hb.Buffer()
    buf.add_str(text)
    buf.guess_segment_properties()
    hb.shape(hbfont, buf, {"kern": True, "liga": True})

    glyphset = font.getGlyphSet()
    order = font.getGlyphOrder()
    out = []
    cursor = 0.0
    for info, pos in zip(buf.glyph_infos, buf.glyph_positions):
        name = order[info.codepoint]
        t = Transform(1, 0, 0, -1, cursor + pos.x_offset, -pos.y_offset)
        path = pathops.Path()
        glyphset[name].draw(TransformPen(path.getPen(glyphSet=glyphset), t))
        path.simplify()
        bpen = BoundsPen(glyphset)
        glyphset[name].draw(TransformPen(bpen, t))
        out.append((path, bpen.bounds))
        cursor += pos.x_advance + tracking * upem
    return out


# ---------------------------------------------------------------- geometry

def ink(glyphs):
    """The bounds of every glyph together."""
    bs = [b for _, b in glyphs if b]
    return min(b[0] for b in bs), min(b[1] for b in bs), max(b[2] for b in bs), max(b[3] for b in bs)


def seams(glyphs):
    """The x midway between each pair of neighboring glyphs."""
    return [(a[2] + b[0]) / 2 for (_, a), (_, b) in zip(glyphs, glyphs[1:])]


def steps(xs, tops, bottom):
    """The corners of a block with a flat bottom and one top per interval of `xs`."""
    pts = [(xs[0], bottom)]
    for x0, x1, top in zip(xs, xs[1:], tops):
        pts += [(x0, top), (x1, top)]
    return pts + [(xs[-1], bottom)]


def fit(bounds, box):
    """The transform that scales `bounds` into `box` (x, y, width, height) and centers it."""
    x0, y0, x1, y1 = bounds
    x, y, w, h = box
    k = min(w / (x1 - x0), h / (y1 - y0))
    return Transform(k, 0, 0, k, x + w / 2 - (x0 + x1) / 2 * k, y + h / 2 - (y0 + y1) / 2 * k)


def wordmark():
    """The wordmark as (block corners, glyphs)."""
    glyphs = shape("spate", WEIGHT)
    x0, _, x1, bottom = ink(glyphs)
    return steps([x0 - SIDE, *seams(glyphs), x1 + SIDE], TOPS, bottom), glyphs


def icon():
    """The icon as (block corners, glyphs, transform of the glyphs), on a 32-unit canvas."""
    glyphs = shape("s", WEIGHT)
    return ICON_BLOCK, glyphs, fit(ink(glyphs), ICON_S_BOX)


# ---------------------------------------------------------------- output

def fmt(v):
    return f"{v:.2f}".rstrip("0").rstrip(".") or "0"


def svg_d(glyphs, t=Transform()):
    """The glyphs' outlines as SVG path data, mapped by `t`."""
    pen = SVGPathPen(None, ntos=fmt)
    for path, _ in glyphs:
        path.draw(TransformPen(pen, t))
    return pen.getCommands()


def polygon_d(points, t=Transform()):
    """A closed polygon as SVG path data, mapped by `t`."""
    return "M" + "L".join(" ".join(map(fmt, t.transformPoint(p))) for p in points) + "Z"
