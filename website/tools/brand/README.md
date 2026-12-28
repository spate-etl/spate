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

The logo is a salmon curled into an s, beside the word `spate`. [`mark.py`](mark.py)
holds the salmon as path data on a 32-unit canvas, in two drawings. `full` is for
the logo, the art, the avatar and the touch icon. `small` is for the icon, with a
larger eye, no spots and fewer fins. To change the shape, edit those paths in a
vector editor and paste them back.

`brandgen.py` sets the word beside the salmon and colors both for each ground.
The logo's box has fixed proportions, `LOGO_W` by `LOGO_H`, because the site's
header and its phone search box are laid out around them. Use the logo at 96 px
wide or more, a height of 44 px; below that, use the icon.

The palette is the `TOKENS` table in `brandgen.py`, written to
[`src/css/brand.css`](../../src/css/brand.css) as `--spate-*` custom properties
and mapped onto Infima by [`src/css/custom.css`](../../src/css/custom.css).
A change to a colour is measured by hand against its floor, 4.5:1 for text and
3:1 for graphics; the site's accessibility sweep covers the text pairs on the
routes it visits and no graphic pair anywhere. `control-contrast.spec.ts`
measures the `flood` pair, because the sweep cannot read text over a drawing.

## Typeface

The word in the logo is Atkinson Hyperlegible Next at weight 800 with no
tracking. The social cards use the same family. Glyphs are shaped with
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
| `img/brand/*-mono.svg`, `img/brand/*-mono-dark.svg` | Grayscale output, one file per ground |
| `img/favicon.svg`, `favicon.ico`, `img/apple-touch-icon.png` | Browser tab, search-result thumbnails and the iOS home screen, via `favicon` and `headTags` |
| `img/brand/social-spate.png` | Open Graph card, via `themeConfig.image` |
| `img/brand/salmon.svg`, `img/brand/salmon-dark.svg` | The 404 page's art, via `src/theme/NotFound/Content` |
| `src/css/brand.css` | Every colour on the site, through `custom.css` |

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
