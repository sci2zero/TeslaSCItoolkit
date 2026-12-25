"""Plain text from titles that carry HTML, JATS or MathML markup."""

from __future__ import annotations

import html
import re

_ANNOTATION = re.compile(
    r"<((?:\w+:)?annotation(?:-xml)?)\b[^<>]*>.*?</\1\s*>", re.IGNORECASE | re.DOTALL
)
_ATTRIBUTE = r"""\s+[\w:.-]+\s*=\s*(?:"[^"]*"|'[^']*'|[^\s"'<>]+)"""
_BREAK = re.compile(
    rf"</?(?:\w+:)?(?:br|p|div|li|ul|ol|td|tr|h[1-6]|sec|title|mspace)(?:{_ATTRIBUTE})*\s*/?>", re.IGNORECASE
)
# Attributes need a value, so the text between "T<Tc" and "P>Pc" is not taken for a tag.
_TAG = re.compile(rf"</?[A-Za-z][\w:.-]*(?:{_ATTRIBUTE})*\s*/?>")


def strip_markup_text(text: str) -> str:
    """Remove tags and unescape entities.

    MathML annotations repeat the formula as TeX, so they are dropped with their content. Tags
    that separate blocks or lines leave a space; inline ones such as ``<sub>`` leave nothing.
    """
    text = _TAG.sub("", _BREAK.sub(" ", _ANNOTATION.sub("", text)))
    return " ".join(html.unescape(text).split())
