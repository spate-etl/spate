"""The Spate logo: a salmon curled into an s, beside the word `spate`.

The salmon is fixed path data on a 32-unit canvas, y pointing down. Letters are
shaped from the typeface, in font units with the baseline at 0 and y pointing
down.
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

WEIGHT = 800
CANVAS = 32  # the salmon's canvas

# Each drawing is a body and the belly on top of it. The body's eye, mouth, gill
# and spots are holes, so it is filled with the even-odd rule. `small` has a
# larger eye, no spots and fewer fins, for the icon at 16 to 32 px.
SALMON = {
    "full": ((
        "M23.247 12.743C22.540 11.618 21.375 9.752 19.900 9.729"
        "C19.452 9.721 19.154 9.856 18.749 9.998C18.537 9.709 18.215 9.317 18.189 8.955"
        "C18.173 8.732 18.236 8.514 18.367 8.333C18.712 7.859 20.026 7.231 20.613 7.137"
        "C21.186 7.045 21.791 7.163 22.288 7.087C22.480 6.914 22.515 6.864 22.615 6.632"
        "C22.009 6.384 21.531 6.232 20.901 6.069C21.299 6.062 21.704 6.079 22.100 6.116"
        "C22.371 6.142 22.657 6.199 22.913 6.185C23.106 5.475 22.448 4.924 21.972 4.512"
        "C20.354 3.112 17.901 2.180 15.749 2.599C14.931 2.758 14.143 3.140 13.460 3.613"
        "C11.151 5.212 10.117 7.922 10.650 10.661C7.949 12.265 10.455 16.835 12.247 18.237"
        "C12.469 17.419 13.028 15.799 13.612 15.223C14.838 16.189 16.796 17.213 17.491 18.637"
        "C16.930 18.839 16.338 19.055 16.026 19.593C16.626 19.604 17.160 19.641 17.757 19.745"
        "C17.741 20.678 17.282 21.817 16.488 22.351C16.224 22.528 15.918 22.647 15.614 22.741"
        "C13.577 23.373 12.181 21.656 10.807 20.428C10.168 19.856 9.499 19.314 8.743 18.903"
        "C9.504 20.368 10.205 21.910 10.593 23.517C10.625 23.650 10.726 24.048 10.729 24.163"
        "C10.733 24.296 10.646 24.664 10.613 24.811C10.231 26.527 9.558 27.923 8.823 29.496"
        "C10.601 28.481 12.167 27.243 13.901 26.187C14.499 25.822 15.116 25.486 15.760 25.211"
        "C16.147 25.047 16.548 24.919 16.930 24.743C18.175 24.168 19.502 23.246 20.370 22.183"
        "C20.815 22.783 21.016 23.319 21.163 24.042C21.421 23.751 21.729 23.221 21.925 22.868"
        "C22.633 21.589 23.398 19.639 22.050 18.520C22.078 18.204 22.127 17.893 22.142 17.571"
        "C22.226 15.771 21.719 14.319 20.796 12.796C21.827 12.505 22.249 12.637 23.247 12.743Z"
        "M19.700 5.010A0.5500 0.5500 0 1 0 20.800 5.010A0.5500 0.5500 0 1 0 19.700 5.010Z"
        "M16.428 3.333C14.379 5.359 15.788 7.282 17.686 7.527"
        "C16.758 6.936 15.348 5.014 16.428 3.333ZM12.500 6.030A0.4200 0.4200 0 1 0 13.340 6.030"
        "A0.4200 0.4200 0 1 0 12.500 6.030ZM13.100 8.990A0.3100 0.3100 0 1 0 13.720 8.990"
        "A0.3100 0.3100 0 1 0 13.100 8.990ZM11.830 11.450A0.3900 0.3900 0 1 0 12.610 11.450"
        "A0.3900 0.3900 0 1 0 11.830 11.450ZM14.610 13.290A0.3400 0.3400 0 1 0 15.290 13.290"
        "A0.3400 0.3400 0 1 0 14.610 13.290ZM16.360 15.480A0.3000 0.3000 0 1 0 16.960 15.480"
        "A0.3000 0.3000 0 1 0 16.360 15.480Z"
    ), (
        "M15.775 25.164C17.536 24.661 19.536 23.371 20.604 21.869"
        "C22.313 19.466 22.661 16.533 21.379 13.851C20.927 12.904 20.302 12.005 19.665 11.176"
        "C19.488 10.947 18.406 9.504 18.302 9.426C18.082 9.263 18.009 9.341 17.861 9.285"
        "C17.807 9.264 17.494 9.054 17.400 9.004C16.773 8.665 15.922 8.350 15.235 8.658"
        "C14.774 8.864 14.363 9.262 14.225 9.758C13.768 11.398 17.030 13.700 18.033 14.795"
        "C19.698 16.612 20.632 19.010 19.628 21.399C18.904 23.122 17.375 24.375 15.775 25.164Z"
    )),
    "small": ((
        "M23.693 12.594C22.986 11.457 21.801 9.521 20.333 9.380"
        "C19.844 9.333 19.435 9.463 18.996 9.654C18.148 8.637 18.306 8.120 19.394 7.468"
        "C19.828 7.208 20.272 6.977 20.770 6.891C21.343 6.792 22.029 6.902 22.502 6.806"
        "C22.690 6.618 22.749 6.517 22.870 6.285C22.266 6.048 21.671 5.844 21.039 5.715"
        "C21.770 5.669 22.438 5.760 23.158 5.829C23.436 5.121 22.723 4.444 22.253 4.018"
        "C20.511 2.444 17.875 1.383 15.516 1.863C14.605 2.048 13.723 2.495 12.974 3.039"
        "C10.536 4.810 9.541 7.633 10.087 10.561C9.493 10.840 9.151 11.364 8.984 11.980"
        "C8.349 14.338 10.221 17.031 11.816 18.590C11.934 18.341 12.020 17.955 12.121 17.660"
        "C12.396 16.858 12.753 16.106 13.242 15.414C14.440 16.355 16.543 17.467 17.291 18.753"
        "C17.978 19.935 17.602 21.669 16.595 22.537C15.852 23.178 14.583 23.418 13.651 23.100"
        "C12.451 22.691 11.233 21.384 10.271 20.549C9.669 20.027 9.023 19.537 8.329 19.145"
        "C8.581 19.788 9.014 20.542 9.305 21.221C9.604 21.919 10.369 23.950 10.391 24.647"
        "C10.396 24.815 10.281 25.287 10.238 25.471C9.966 26.634 9.533 27.775 9.046 28.864"
        "C8.849 29.307 8.569 29.810 8.407 30.238C10.380 29.112 12.168 27.708 14.129 26.597"
        "C14.669 26.291 15.222 26.011 15.797 25.775C16.148 25.631 16.510 25.513 16.857 25.356"
        "C17.507 25.063 18.239 24.623 18.829 24.215C21.727 22.210 23.151 18.650 22.257 15.211"
        "C22.007 14.250 21.630 13.484 21.126 12.638C21.794 12.326 22.971 12.422 23.693 12.594Z"
        "M19.640 4.540A0.7400 0.7400 0 1 0 21.120 4.540A0.7400 0.7400 0 1 0 19.640 4.540Z"
        "M16.326 2.669C13.915 4.955 15.479 7.088 17.723 7.324"
        "C17.004 6.545 15.440 4.411 16.326 2.669Z"
    ), (
        "M18.043 9.162C17.468 8.772 16.433 8.234 15.720 8.274"
        "C14.884 8.322 13.943 9.104 13.994 9.998C14.014 10.335 14.257 10.815 14.428 11.108"
        "C15.214 12.459 16.583 13.367 17.679 14.452C19.669 16.421 20.910 19.137 19.707 21.882"
        "C18.967 23.570 17.327 25.008 15.683 25.779C16.644 25.506 17.341 25.148 18.184 24.632"
        "C18.971 24.151 19.718 23.604 20.337 22.917C22.243 20.805 22.983 17.822 22.221 15.078"
        "C21.776 13.473 20.818 12.060 19.817 10.748C19.605 10.470 18.788 9.333 18.566 9.226"
        "C18.384 9.138 18.233 9.155 18.043 9.162Z"
    )),
}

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


def salmon_box(drawing):
    """The bounds of a drawing's body, which holds the belly."""
    pen = BoundsPen(None)
    parse_path(SALMON[drawing][0], pen)
    return pen.bounds


# ---------------------------------------------------------------- output

def fmt(v):
    return f"{v:.2f}".rstrip("0").rstrip(".") or "0"


def svg_d(glyphs, t=Transform()):
    """The glyphs' outlines as SVG path data, mapped by `t`."""
    pen = SVGPathPen(None, ntos=fmt)
    for path, _ in glyphs:
        path.draw(TransformPen(pen, t))
    return pen.getCommands()


def salmon_d(drawing, t=Transform()):
    """A drawing's body and belly as SVG path data, mapped by `t`."""
    out = []
    for d in SALMON[drawing]:
        pen = SVGPathPen(None, ntos=fmt)
        parse_path(d, TransformPen(pen, t))
        out.append(pen.getCommands())
    return out
