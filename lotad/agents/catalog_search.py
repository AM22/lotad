"""Bounded query variants, never replacements for extracted or catalog metadata."""

from __future__ import annotations

import re
import unicodedata

MAX_TITLE_QUERIES = 3
_PARENTHESES = re.compile(r"\([^)]*\)")
# A dot also separates the credit: "feat.ytr" need not have a following space.
_FEATURE = re.compile(r"(?:\s+|\s*[\[(])(?:feat|ft|featuring)(?:\.\s*|\s+).+$", re.IGNORECASE)
# Compact only kana/kanji gaps; Latin words and version numbers keep their boundaries.
_JAPANESE_LETTER = r"\u3041-\u3096\u30a1-\u30fa\u30fc-\u30ff\u3400-\u4dbf\u4e00-\u9fff々"
_JAPANESE_GAP = re.compile(rf"(?<=[{_JAPANESE_LETTER}]) +(?=[{_JAPANESE_LETTER}])")
_VERSION_LABEL = re.compile(r"\b(?:remix|mix|ver(?:sion)?|edit|remaster(?:ed)?)\b\.?", re.I)


def circle_search_name(name: str) -> str:
    # Lookup-only stripping prevents stray LLM parentheticals from hiding circle matches.
    query = _PARENTHESES.sub(lambda m: "" if m.group().isascii() else m.group(), name)
    return " ".join(query.split()) or name.strip()


def search_name(name: str) -> str:
    """Normalize typography while retaining all words, including version evidence."""
    # Normalize full-width forms, e.g. ｙｔｒ -> ytr.
    name = unicodedata.normalize("NFKC", name)
    # Unicode P* categories are punctuation; +, =, ~, etc. are symbols, so list them too.
    # Replace separators with spaces to avoid joining neighboring words.
    name = "".join(
        " " if unicodedata.category(ch).startswith("P") or ch in "+<=>^`|~" else ch for ch in name
    )
    words = name.split()
    # Join letter-spaced titles like H E A D L E S S, but leave ordinary words alone.
    # Require at least three tokens so two-token names are not joined.
    if len(words) >= 3 and all(len(word) == 1 for word in words):
        return "".join(words)
    return " ".join(words)


def title_search_names(name: str) -> list[str]:
    """Try full-title spellings before focused/core fallbacks; at most three queries.

    A fallback may retrieve other versions, which still need feedback validation
    against the unchanged source metadata.
    """
    return _title_variants(name)[:MAX_TITLE_QUERIES]


def _title_variants(name: str) -> list[str]:
    """Keep full-title spelling variants ahead of fallbacks that remove version labels."""
    normalized = unicodedata.normalize("NFKC", name)
    focused = _FEATURE.sub("", normalized)

    def focus_parenthetical(match: re.Match[str]) -> str:
        content = match.group()[1:-1]
        # Drop generic version words but retain names/numbers: (FN2 Remix ver) -> FN2.
        if _VERSION_LABEL.search(content):
            return " " + _VERSION_LABEL.sub("", content) + " "
        # Unrecognized parentheticals stay intact until the separate core fallback.
        return match.group()

    focused = _PARENTHESES.sub(focus_parenthetical, focused)
    # Parentheticals and bracket tags can be credits, translations or version labels.
    # They are removed only in the final, broader query, not from the stored title.
    core = re.sub(r"\([^)]*\)|\[[^]]*\]", " ", _FEATURE.sub("", normalized))
    # A release's paired wave-dash subtitle is often spelled differently by uploaders.
    core = re.sub(r"[~〜][^~〜]+[~〜]\s*$", "", core)
    queries: list[str] = []
    for value in (normalized, focused, core):
        query = search_name(value)
        # Japanese interpuncts/spaces may be absent in another spelling of the same title.
        queries.extend((query, _JAPANESE_GAP.sub("", query)))
    return list(dict.fromkeys(query for query in queries if query))


def title_match_rank(title: str, names: list[str]) -> int | None:
    """Rank title/alias overlap for retrieval only; lower is more specific."""
    # Local comparisons can use every spelling; only outgoing queries have the three-query cap.
    queries = [query.casefold() for query in _title_variants(title)]
    # Compare variant pairs and return one best rank, not a list of search results.
    ranks = [
        left + right
        for name in names
        for right, variant in enumerate(_title_variants(name))
        for left, query in enumerate(queries)
        if query == variant.casefold()
    ]
    return min(ranks) if ranks else None
