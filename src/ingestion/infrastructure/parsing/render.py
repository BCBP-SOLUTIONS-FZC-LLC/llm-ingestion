"""Page images for lane B: a PDF page or an image file as one JPEG on a white background.

PROVISIONAL (tracker 4b): ``pypdfium2`` (BSD-3-Clause or Apache-2.0, with PDFium under BSD-3 and
the licences listed in its wheel) renders a PDF page; ``Pillow`` (MIT-CMU) flattens and encodes.
Every page is flattened onto white before it is sent: R&G's local OCR stand-in read a PNG with a
transparent background as an empty page (22 December 2026). Runs only in the sandbox child, because
the renderer and the image decoders are native code reading untrusted bytes.
"""

from __future__ import annotations

import io
import math

import pypdfium2 as pdfium
from PIL import Image

from ingestion.infrastructure.parsing.common import ReadError

JPEG_QUALITY = 85  # a design default, not measured
Image.MAX_IMAGE_PIXELS = 200_000_000  # Pillow refuses more (a decompression bomb) as an error


def _flatten(im: Image.Image) -> Image.Image:
    """An RGB image: any transparency composited onto white, any mode converted."""
    if im.mode in ("RGBA", "LA") or (im.mode == "P" and "transparency" in im.info):
        rgba = im.convert("RGBA")
        white = Image.new("RGBA", rgba.size, (255, 255, 255, 255))
        return Image.alpha_composite(white, rgba).convert("RGB")
    return im.convert("RGB")


def _jpeg(im: Image.Image, max_pixels: int) -> bytes:
    w, h = im.size
    if w * h > max_pixels:
        k = math.sqrt(max_pixels / (w * h))
        im = im.resize((max(1, int(w * k)), max(1, int(h * k))), Image.Resampling.LANCZOS)
    out = io.BytesIO()
    im.save(out, "JPEG", quality=JPEG_QUALITY)
    return out.getvalue()


def render_pdf_page(data: bytes, page: int, dpi: int, max_pixels: int) -> bytes:
    """Page ``page`` (from 1) at ``dpi``, scaled down to ``max_pixels`` if larger."""
    try:
        pdf = pdfium.PdfDocument(data)
        try:
            pg = pdf[page - 1]
            w, h = pg.get_size()
            scale = dpi / 72
            if w * h * scale * scale > max_pixels:
                scale = math.sqrt(max_pixels / (w * h))  # never render past the cap
            bitmap = pg.render(scale=scale, fill_color=(255, 255, 255, 255))
            return _jpeg(_flatten(bitmap.to_pil()), max_pixels)
        finally:
            pdf.close()
    except pdfium.PdfiumError as exc:
        raise ReadError("password_protected" if "assword" in str(exc) else "corrupt_file") from None
    except IndexError, ValueError:
        raise ReadError("corrupt_file") from None


def image_frames(data: bytes) -> int:
    """How many frames (pages) the image file has."""
    try:
        with Image.open(io.BytesIO(data)) as im:
            return int(getattr(im, "n_frames", 1))
    except MemoryError:
        raise
    except Exception:
        raise ReadError("corrupt_file") from None


def render_image(data: bytes, frame: int, max_pixels: int) -> bytes:
    """Frame ``frame`` (from 1) of an image file, flattened, scaled to ``max_pixels``."""
    try:
        with Image.open(io.BytesIO(data)) as im:
            im.seek(frame - 1)
            return _jpeg(_flatten(im), max_pixels)
    except Image.DecompressionBombError:
        raise ReadError("decompressed_bytes") from None
    except MemoryError:
        raise
    except Exception:
        raise ReadError("corrupt_file") from None
