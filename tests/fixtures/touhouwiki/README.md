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
