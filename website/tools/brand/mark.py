"""The Spate logo: three streams that join into an S, beside the word `spate`.

The symbol and the icon are fixed path data on a 32-unit canvas, y pointing down.
Letters are shaped from the typeface, in font units with the baseline at 0 and y
pointing down.
"""
import io
import pathlib

import pathops
import uharfbuzz as hb
from fontTools.misc.transform import Transform
from fontTools.pens.boundsPen import BoundsPen
from fontTools.pens.svgPathPen import SVGPathPen
from fontTools.pens.transformPen import TransformPen
from fontTools.svgLib.path import parse_path
from fontTools.ttLib import TTFont
from fontTools.varLib import instancer

HERE = pathlib.Path(__file__).parent
TEXT_FONT = HERE / ".cache" / "AtkinsonHyperlegibleNext.ttf"
CODE_FONT = HERE / ".cache" / "AtkinsonHyperlegibleMono.ttf"

WEIGHT = 700
TRACKING = -0.03  # em, between the letters of the word
CANVAS = 32

# The symbol. BODY is its whole shape, with the two gaps between the streams as
# holes, so it is filled with the even-odd rule. MIDDLE and LOWER are the two
# colored streams. They meet along one curve and thin to the same point, at the top
# of the bowl.
BODY = (
    "M27 2H12A8.5 8.5 0 0 0 12 19H19A1.5 1.5 0 0 1 19 22H5V30H19A8 8 0 0 0 19 14H12"
    "A1.5 1.5 0 0 1 12 11H27Z"
    "M27 4H12A6.6667 6.6667 0 0 0 12 17.3333A5.9167 5.9167 0 0 1 12 5.5H27Z"
    "M27 7.5H12A4.0833 4.0833 0 0 0 12 15.6667A3.3333 3.3333 0 0 1 12 9H27Z"
)
MIDDLE = (
    "M27 5.5H12A5.9167 5.9167 0 0 0 12 17.3333C16 17.3333 16.2 14.35 19 14"
    "C16.34 14.2 15.15 15.6667 12 15.6667A4.0833 4.0833 0 0 1 12 7.5H27Z"
)
LOWER = (
    "M27 9H12A3.3333 3.3333 0 0 0 12 15.6667C15.15 15.6667 16.34 14.2 19 14"
    "H12A1.5 1.5 0 0 1 12 11H27Z"
)
BOX = (3.5, 2, 27, 30)  # the symbol's bounds
JOIN = 14  # the streams run free above this y and join the body below it

# LOWER on the 404 page: it turns back before it reaches the symbol.
TURNED_BACK = "M27 9H34A5 5 0 0 0 34 19H27V17H34A3 3 0 0 1 34 11H27Z"

# The icon: the same S as one stream. Its straight edges and outer extremes fall
# on whole pixels at 16 px.
ICON = "M26 2H11A7 7 0 0 0 11 16H18A3 3 0 0 1 18 22H4V30H18A10 10 0 0 0 18 10H11A2 2 0 0 1 11 6H26Z"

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


def outline(d):
    """Path data as a shape that the boolean operations take."""
    p = pathops.Path()
    parse_path(d, p.getPen())
    p.fillType = pathops.FillType.EVEN_ODD
    return p


def reach(d, left, right):
    """A symbol path with its arms run to x = `right` and its body to x = `left`."""
    return d.replace("M27 ", f"M{right} ").replace("H27", f"H{right}").replace("H5V", f"H{left}V")


def streams(left=5, right=27, turned_back=False):
    """The body and the two colored streams, as three shapes that do not overlap above JOIN.

    The body is cut away under the free part of the colored streams, so its color
    does not show round their edges. For the same reason the middle stream runs on
    under the lower one where the two meet. With `turned_back` the lower stream
    leaves the body altogether."""
    body, middle, lower = (outline(reach(d, left, right)) for d in (BODY, MIDDLE, LOWER))
    free = outline(f"M{left} 0H{right}V{JOIN}H{left}Z")
    for stream, whole in ((middle, False), (lower, turned_back)):
        taken = stream if whole else pathops.op(stream, free, pathops.PathOp.INTERSECTION)
        body = pathops.op(body, taken, pathops.PathOp.DIFFERENCE)
    if turned_back:
        lower = outline(reach(TURNED_BACK, left, right))
    else:
        meeting = outline(f"M12 {JOIN}H{right}V{CANVAS}H12Z")
        under = pathops.op(lower, meeting, pathops.PathOp.INTERSECTION)
        middle = pathops.op(middle, under, pathops.PathOp.UNION)
    return body, middle, lower


# ---------------------------------------------------------------- output

def fmt(v):
    return f"{v:.2f}".rstrip("0").rstrip(".") or "0"


def svg_d(glyphs, t=Transform()):
    """The glyphs' outlines as SVG path data, mapped by `t`."""
    pen = SVGPathPen(None, ntos=fmt)
    for path, _ in glyphs:
        path.draw(TransformPen(pen, t))
    return pen.getCommands()


def shape_d(shape, t=Transform()):
    """One shape's outline as SVG path data, mapped by `t`."""
    return svg_d([(shape, None)], t)
