#!/usr/bin/env bash
# Run from the repository root with poppler-utils installed.
set -euo pipefail
export LC_ALL=C
out=dist/pages
mkdir -p "$out/preview"
cp docs/ConfigStream.pdf "$out/report.pdf"
cp docs/ConfigStream-Slides.pdf "$out/slide.pdf"
cp docs/ConfigStream-Canva-History-Example.pdf docs/ConfigStream-Canva-History-Example.pptx "$out/"
command -v pdfinfo >/dev/null || { echo "pdfinfo is required (install poppler-utils)" >&2; exit 1; }
command -v pdftoppm >/dev/null || { echo "pdftoppm is required (install poppler-utils)" >&2; exit 1; }

# The scrolling reader loads nearby previews. Keep the PDFs byte-for-byte intact.
for file in report slide; do
  rm -f "$out/preview/$file"-*.jpg
  pages=$(pdfinfo "$out/$file.pdf" | awk '/^Pages:/ {print $2}')
  test "$pages" -gt 0
  pdftoppm -scale-to 2160 -jpeg -jpegopt quality=92,optimize=y \
    "$out/$file.pdf" "$out/preview/$file"
  for ((i=1; i<=pages; i++)); do
    test -s "$out/preview/$file-$(printf '%02d' "$i").jpg"
  done
  echo "$file: $pages pages"
done
cp site/index.html site/style.css site/reader.js site/flow.js site/stack.svg site/mark.svg \
  site/geist.woff2 site/geist-license.txt site/history-example.png "$out/"
