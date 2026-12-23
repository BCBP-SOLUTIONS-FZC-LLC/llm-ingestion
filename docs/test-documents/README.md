# Test documents for the ten-document fixture set

One folder per case of the fixture set in Ingestion Service LLD §18.10. These are **public stand-in
documents**, not tender material from Tender or the TL. They do **not** replace the 30 to 50 real
tender documents the parse scorecard needs (LLD §18.8, OQ-29); they give the parse, chunk and
intake tests something real to read until those arrive.

Every file here is either a public document with a licence checked on its source page, or a file we
made from one of them (marked **derived**). Nothing here holds customer data.

## Licence and attribution

The Word files and the PDF come from GOV.UK publications of the Cabinet Office (the Mid-Tier
Contract). The publication pages carry the footer "All content is available under the Open Government
Licence v3.0, except where otherwise stated", and the PDF is marked "© Crown copyright 2026". The
Word files carry no licence text inside them; their licence rests on their publication page.

> Contains public sector information licensed under the Open Government Licence v3.0
> (https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/).

Not checked: whether any single paragraph inside these documents is third-party material. The
publication pages state none.

## The cases

| # | Case (LLD §18.10) | Status | Files |
|---|---|---|---|
| 01 | Born-digital PDF with tables | Real | `01-born-digital-pdf-with-tables/mid-tier-contract-buyer-guidance-v1.3B.pdf` |
| 02 | Bill of quantities in Excel | **Not sourced** | see `02-bill-of-quantities-excel/README.md` |
| 03 | Word specification | Real | three `.docx` files in `03-word-specification/` |
| 04 | Scanned PDF | Real (a 1881 book scan, not a tender; public-domain status stated by the Library of Congress, not a licence) | two PDFs in `04-scanned-pdf/`, see its `README.md` |
| 05 | Bilingual or right-to-left page | **Not sourced** | see `05-bilingual-right-to-left/README.md` |
| 06 | Password-protected file | Derived | `06-password-protected/mid-tier-buyer-guidance-pages-1-3.protected.pdf` |
| 07 | Corrupt file | Derived | `07-corrupt/mid-tier-buyer-guidance.truncated.pdf` |
| 08 | Near-empty scan | Made by us, not a real scan | `08-near-empty-scan/near-empty-scan.pdf` |
| 09 | Duplicate of another fixture | Derived | `09-duplicate/mid-tier-schedule-2-specification-copy.docx` |
| 10 | Second version of one fixture | Derived | `10-second-version/mid-tier-schedule-3-charges-v1.3A.v2.docx` |

## Files

Retrieved 22 December 2026, over HTTPS with `curl`, into a scratch folder outside this repository. The page column
is the GOV.UK publication the file is attached to.

| File | Source | SHA-256 | What it holds (checked) |
|---|---|---|---|
| `01-.../mid-tier-contract-buyer-guidance-v1.3B.pdf` | https://assets.publishing.service.gov.uk/media/69ef5f53ed93f72cf8163436/Buyer_Guidance_-_Mid-Tier_Contract_v1.3B_2026_-_Final.pdf (page: https://www.gov.uk/government/publications/guidance-on-the-mid-tier-contract, updated 27 April 2026) | `3951d16266254bf1c016a95460124894f636c1661453430518b9e81f97118f33` | 60 pages, 605,733 bytes, text layer on every page, not encrypted. Multi-column comparison tables from page 4 (the contract selection guide), found by a layout read of the pages |
| `03-.../mid-tier-core-terms-v1.3A.docx` | https://assets.publishing.service.gov.uk/media/68aeee2b960e2d135b4c8e85/Mid-Tier_Core_Terms_Word_v1.3A_2025.docx (page: https://www.gov.uk/government/publications/the-mid-tier-contract-core-terms, updated 1 September 2025) | `c3d056e64cac0fe18a00dc1cb0ff3a1d838b9b9391931fea0c4c505f5d7197e4` | 99,717 bytes, 510 paragraphs, no tables |
| `03-.../mid-tier-schedule-2-specification-v1.3.docx` | https://assets.publishing.service.gov.uk/media/67b48d12d15c152ea555bed8/Mid-Tier_Schedule_02__Specification__-_Word_v1.3_2025.DOCX (page: https://www.gov.uk/government/publications/the-mid-tier-contract-schedule-2-specification, updated 21 February 2025) | `ebc3b391dd86b6af510a555ec2a731f076b43e6cd9c18579550d478c15b2483e` | 36,663 bytes, 17 paragraphs, no tables |
| `03-.../mid-tier-schedule-3-charges-v1.3A.docx` | https://assets.publishing.service.gov.uk/media/68aef0f72f1856648215589e/Mid-Tier_Schedule_03__Charges__-_Word_v1.3A_2025.DOCX (page: https://www.gov.uk/government/publications/the-mid-tier-contract-schedule-3-charges, updated 1 September 2025) | `918e9959d5fa4a0fcbfd0aa979b5d8f08d16b08267fe1d3ff4b7a710e79f6e64` | 54,986 bytes, 83 paragraphs, **5 tables** (rate cards, a 4-column charges table, an 11-column table) |
| `04-.../hallett-frame-houses-1881.scan-pages-13-20.image-only.pdf` | Internet Archive item `specificationsfo00hall` (Hallett, 1881), derived by us: pages 13 to 20, grey, 60 percent, JPEG 75 | `ae1a372a09f141bac4867f3b4c337394fe6543585b3fbeff6006a29a171fcfd0` | 8 pages of images, no text layer (the README states 0 characters by `pypdf`). Verified here against the SHA-256 given with the file |
| `04-.../hallett-frame-houses-1881.full.archive-org-text-layer.pdf` | the same item's own PDF, unchanged | `675bd9a81eab7b2881bedbd3b5bd9bddc22e0b5cd5d2465d31d44371339d52e7` | 68 pages with the archive's poor machine OCR as a hidden text layer. Verified here against the SHA-256 given with the file |
| `04-.../hallett-frame-houses-1881.scan-pages-13-20.image-only.pdf` | Internet Archive item `specificationsfo00hall` (Hallett, 1881), derived by us: pages 13 to 20, grey, 60 percent, JPEG 75 | `ae1a372a09f141bac4867f3b4c337394fe6543585b3fbeff6006a29a171fcfd0` | 8 pages of images, no text layer (the README states 0 characters by `pypdf`). Verified here against the SHA-256 given with the file |
| `04-.../hallett-frame-houses-1881.full.archive-org-text-layer.pdf` | the same item's own PDF, unchanged | `675bd9a81eab7b2881bedbd3b5bd9bddc22e0b5cd5d2465d31d44371339d52e7` | 68 pages with the archive's poor machine OCR as a hidden text layer. Verified here against the SHA-256 given with the file |

## Derived files (made by us on 22 December 2026, with pikepdf, Pillow and python-docx)

| File | Made from | How | Checked |
|---|---|---|---|
| `06-.../…protected.pdf` | pages 1 to 3 of the PDF in 01 | AES-256, user password `fixture-test-password`, owner password `fixture-owner-password`. Both are published test values and protect nothing real | opening without a password is refused; with the user password it opens with 3 pages |
| `07-.../…truncated.pdf` | the PDF in 01 | the first 45 percent of its bytes, so the cross-reference table and trailer are gone | a strict read and a lenient read both fail with `PdfReadError` |
| `08-.../near-empty-scan.pdf` | none (drawn) | one white A4 page at 150 dpi with five small specks and no text layer | 1 page, 0 characters of text |
| `09-.../…copy.docx` | `03-.../mid-tier-schedule-2-specification-v1.3.docx` | byte-identical copy under another name | same SHA-256 as its original, `ebc3b391dd86b6af…` |
| `10-.../…v2.docx` | `03-.../mid-tier-schedule-3-charges-v1.3A.docx` | one clause edited: "at least three (3) Months' notice" became "at least six (6) Months' notice" (the notice before a Review Date). Nothing else changed by hand, but python-docx re-wrote the file, so its bytes and size differ more than one edit would | the edited paragraph reads "six (6)" |

## Not covered by anything here

- A real scanned tender page, a bill of quantities in Excel (case 02) and an Arabic and English page
  (case 05). See the README files of 02, 04 and 05. Case 04 is a real scan of a 19th-century building
  specification: it exercises the OCR lane but is not a tender package and does not close A3.3.
- These are contract templates, not construction tender packages: there are no drawings, no
  measured quantities and no priced items.
