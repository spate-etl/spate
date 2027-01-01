# Brand assets

The Spate wordmark and icon, and the images uploaded to GitHub by hand.

Everything in `website/static/img/brand/`, plus `logo.svg`, `favicon.svg` and `apple-touch-icon.png` in `website/static/img/`,
`website/static/favicon.ico`, the slide deck in `website/static/brand/`, and
the colour tokens in
`website/src/css/brand.css`, is **generated**. Change
[`brandgen.py`](brandgen.py) and re-run, rather than editing an asset:

```sh
./website/tools/brand/generate.sh
```

The script creates its own virtualenv, installs the versions pinned in
[`requirements.txt`](requirements.txt), fetches the typeface, writes the SVG
sources, then rasterises the PNGs. It needs `python3`, plus `resvg` and `oxipng`
for the raster step (`brew install resvg oxipng`). Without those it writes the
SVGs, names what it could not refresh, and exits non-zero.

## The logo

The logo is a symbol beside the word `spate`. The symbol is an S made of three streams
that join into one. [`mark.py`](mark.py) holds it as path data on a 32-unit canvas: the
body, and the two colored streams on top of it. Past the top bend each colored stream goes
on as a tail, which widens round the lower bend and fades into the body. `brandgen.py` draws
the fade as a linear gradient. The icon is a second drawing in the same file, with one
stream. Use it where the symbol is under 24 px tall.

The straight edges of the icon fall on even units, which are whole pixels at 16 px. Keep
them there when you change it.

`brandgen.py` sets the word beside the symbol and colors both for each ground. The width of
the logo follows from the shaped word. The header and its phone search box are laid out
around that width, so run the `docs-layout` spec after a change to the word. Use the logo at
88 px wide or more, which is 24 px tall. Below that, use the icon.

The 404 page has a drawing of its own. Its streams run off the right of the window, its body
runs off the left, and the orange stream turns back. The gray stream takes the room that the
orange one leaves, and fades into the body alone. The page's layout in
[`src/css/site.css`](../../src/css/site.css) works in units of that drawing: it is 28 units
tall, the heavy bar is the last 8, and the bend is in the middle of the file.

The title slide of the deck runs the symbol across the slide in the same way, with all three
streams joined.

The palette is the `TOKENS` table in `brandgen.py`, written to
[`src/css/brand.css`](../../src/css/brand.css) as `--spate-*` custom properties
and mapped onto Infima by [`src/css/custom.css`](../../src/css/custom.css).
A change to a colour is measured by hand against its floor, 4.5:1 for text and
3:1 for graphics; the site's accessibility sweep covers the text pairs on the
routes it visits and no graphic pair anywhere. `control-contrast.spec.ts`
measures the `flood` pair, because the sweep cannot read text over a drawing.
`search-results.spec.ts` measures the text of the search results, because axe
leaves a result undecided when its text is cut short.

## Typeface

The word in the logo is Atkinson Hyperlegible Next at weight 700 with a tracking
of -0.03 em. The social cards use the same family. Glyphs are shaped with
HarfBuzz and baked to outlines, so no image carries a font dependency and the
repository never redistributes font software. The site sets its text in the same
family and its code in Atkinson Hyperlegible Mono, served from the
`@fontsource-variable/atkinson-hyperlegible-next` and
`@fontsource-variable/atkinson-hyperlegible-mono` packages (SIL Open Font
License 1.1) at build time; those files are a dependency, not part of the
repository.

`brandgen.py` fetches both upstream files from `google/fonts` and pins each by
SHA-256. A digest mismatch stops the run, since the artwork would otherwise be
drawn from a different source.

## What goes where

The site picks these up from the config. Nothing to do by hand:

| Asset | Used by |
| --- | --- |
| `img/brand/wordmark.svg`, `img/brand/wordmark-dark.svg` | Navbar, via `logo.src` and `logo.srcDark`, and the footer |
| `img/logo.svg` | The icon, for pages that set it beside their own text |
| `img/brand/*-mono.svg`, `img/brand/*-mono-dark.svg` | Places that take one color, one file per ground |
| `img/favicon.svg`, `favicon.ico`, `img/apple-touch-icon.png` | Browser tab, search-result thumbnails and the iOS home screen, via `favicon` and `headTags` |
| `img/brand/social-spate.png` | Open Graph card, via `themeConfig.image` |
| `img/brand/symbol.svg`, `img/brand/symbol-dark.svg` | The symbol alone, on the brand page |
| `img/brand/not-found.svg`, `img/brand/not-found-dark.svg` | The 404 page's art, via `src/theme/NotFound/Content` |
| `src/css/brand.css` | Every colour on the site, through `custom.css` |

The docs.rs page of the `spate` crate loads `img/brand/avatar.svg` and `img/favicon.svg` from
the site. Each published version keeps its links, so do not move or rename either file.

These three are uploaded by hand. GitHub exposes no REST endpoint for either
kind, so there is nothing to script:

| Asset | Where it goes |
| --- | --- |
| `avatar.png` (512×512) | `github.com/organizations/spate-etl/settings/profile` → Profile picture |
| `social-spate.png` (1280×640) | `spate-etl/spate` → Settings → Social preview |
| `social-benchmark.png` (1280×640) | `spate-etl/benchmark` → Settings → Social preview |

The avatar and the touch icon are full-bleed squares on the dark tile, with no
corner radius of their own: the platform rounds them, and a baked-in radius
double-rounds the corners.

`brand/spate-slides.pptx` is the starter deck [`slides.py`](slides.py) writes:
title, section, content, code and closing slides on both grounds. Its text
boxes name Atkinson Hyperlegible Next and Mono, Regular and Bold, as the static
files from Google Fonts install them. Reruns write the same bytes.

`wordmark.png` and `wordmark-dark.png` are for READMEs and anywhere else that
takes no SVG. The READMEs of released versions load both from the main branch,
so keep both names.
