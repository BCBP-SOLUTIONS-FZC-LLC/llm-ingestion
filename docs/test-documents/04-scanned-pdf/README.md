# 04-scanned-pdf: a real scan, no tender

Case 04 in the ten-document fixture set (Ingestion Service LLD section 18.10): a scanned PDF that has no text layer, so only the OCR lane can read it.

Source: Internet Archive item `specificationsfo00hall`, "Specifications for frame houses, ranging in cost from two thousand to twenty thousand dollars", W. T. Hallett, New York, Bicknell & Comstock, 1881 (third edition), 70 page images.
Status text on the item page (its metadata field `possible-copyright-status`): "The Library of Congress is unaware of any copyright restrictions for this item." That is a statement of status, not a licence; the book is a US publication of 1881.
Retrieved 22 December 2026 from archive.org (the original page images, `specificationsfo00hall_jp2.zip`, and the item's PDF).

| File | What it is | SHA-256 |
|---|---|---|
| `hallett-frame-houses-1881.scan-pages-13-20.image-only.pdf` | Derived by us: pages 13 to 20 of the scan (the title page and the start of the specifications), grey, scaled to 60 percent (1582 x 2123 px), JPEG quality 75, one image per page, **no text layer** (0 characters by `pypdf`). The page size in the PDF (240 px per inch) is a layout choice; the pixels are the scan | `ae1a372a09f141bac4867f3b4c337394fe6543585b3fbeff6006a29a171fcfd0` |
| `hallett-frame-houses-1881.full.archive-org-text-layer.pdf` | The item's own PDF, unchanged, 68 pages. It carries the archive's machine OCR as a hidden text layer, which is poor (page 13 reads "FBOM", "tlCEZlSTELL &; CO OS-CS O?OC IC"). Useful to test that routing does not trust a bad embedded text layer | `675bd9a81eab7b2881bedbd3b5bd9bddc22e0b5cd5d2465d31d44371339d52e7` |

What this is not: a tender package. It is a real 19th-century building specification, scanned, in English. It does not cover tables, right-to-left script or modern scans. It does not replace the real scanned tender pages the scorecard needs.
