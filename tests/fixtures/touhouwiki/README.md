# Touhou Wiki response fixtures

JSON responses supplied by the user from Touhou Wiki's API sandbox during PR #52 review.
The index text is an excerpt of the inline Imperishable Night/Spell Cards response;
only the introduction and link list are retained. Route B responses are not captured.

Source pages are identified by each JSON response's parse.title. API requests use
https://en.touhouwiki.net/api.php with action=parse, format=json, formatversion=2,
prop=wikitext|categories, and page=<title>. These fixtures verify parsing, not
automated access through the wiki's bot protection.

Source: Touhou Wiki (https://en.touhouwiki.net/). Text is available under
Creative Commons Attribution-ShareAlike; see https://en.touhouwiki.net/wiki/Touhou_Wiki:Copyrights.

The eosd_stage2.json response was captured through LOTAD's visible browser
transport on 2026-11-29 using the same parse endpoint (prop=wikitext). It
contains 15 Spell Card Info entries with nested Spell Card Info/owner wrappers.

The audit/ directory contains MusicRoom excerpts captured via the visible browser
on 2026-11-29 for all 21 configured games, including TH03/09/19. Music excerpts
retain category/title/titleEN fields verbatim; surrounding prose and other fields
are omitted. They are excerpts, not complete API response recordings. Spell-card
responses retain full API JSON. Source page titles are included in each file.
