"""Extract explicit lyricist credit lines without guessing artist identities."""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass

_LABEL = re.compile(
    r"(?<!\w)(?P<label>lyricist|lyrics?|作詞|作词|歌詞)"
    r"(?:\s*/\s*(?:lyricist|lyrics?|作詞|作词))*"
    r"\s*(?:&\s*music\s*)?(?::|/|\bby\b)\s*(?P<value>.*)",
    re.IGNORECASE,
)
_OTHER_CREDIT = re.compile(
    r"\s+[/|;]\s*(?:arrang(?:e|ed|er|ement)|vocals?|singer|music|composer|"
    r"illustration|編曲|作曲|歌唱)\s*(?::|by\b)",
    re.IGNORECASE,
)
_TRANSLATION = re.compile(r"translation|translated|english|kanji|romaji|subtitles?", re.I)
_COMBINED_ROLES = re.compile(
    r"^(?:(?:arrang(?:e|ement)|remix|vocals?|music|compose|作曲|編曲|歌唱|歌|アレンジ)"
    r"\s*[/&,・]\s*)*$",
    re.I,
)


@dataclass(frozen=True)
class LyricistCredit:
    name: str
    source_line: str
    explicit_author: bool


def normalize_artist_name(name: str) -> str:
    """Normalize script width, casing, and whitespace without fuzzy matching."""
    return " ".join(unicodedata.normalize("NFKC", name).casefold().split())


def parse_lyricist_credits(description: str) -> list[LyricistCredit]:
    """Parse one-line credits; never interpret the body following a Lyrics heading."""
    credits: list[LyricistCredit] = []
    for source_line in description.splitlines():
        line = unicodedata.normalize("NFKC", source_line).strip()
        match = _LABEL.search(line)
        if match is None:
            continue
        prefix = line[: match.start()]
        if _TRANSLATION.search(prefix):
            continue
        # Allow decorative prefixes, combined roles, and inline labelled credits.
        prefix = re.sub(r"^[\W_]+", "", prefix).removeprefix("ミ").strip()
        if (
            prefix
            and not _COMBINED_ROLES.fullmatch(prefix)
            and not (":" in prefix and re.search(r"[/|;]\s*$", prefix))
        ):
            continue
        value = _OTHER_CREDIT.split(match["value"], maxsplit=1)[0].strip()
        # A credit may end with an attribution URL. Keep the original line as evidence.
        value = re.split(r"\s*[\[「(]?\s*https?://", value, maxsplit=1)[0].rstrip(" /|[「(")
        if not value or len(value) > 160 or value.casefold() in {"unknown", "n/a", "none", "不明"}:
            continue
        credits.append(
            LyricistCredit(
                name=value,
                source_line=source_line.strip(),
                # 歌詞 can introduce actual lyrics rather than their author's name.
                explicit_author=match["label"] != "歌詞",
            )
        )
    return credits
