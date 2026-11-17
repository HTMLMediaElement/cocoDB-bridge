"""Give outbound bare HTTP(S) URLs an explicit Markdown boundary.

Unescaped CJK prose/full-width punctuation and sentence punctuation are not part
of a bare URL. Percent-encode these characters when they belong to the URL.
Existing Markdown links, autolinks, code and HTML comments remain untouched.
"""

import re

FENCE = re.compile(
    r"(?ms)^[ \t]*(`{3,})[^\n]*\n.*?(?:^[ \t]*\1`*[ \t]*(?:\n|$)|\Z)"
    r"|^[ \t]*(~{3,})[^\n]*\n.*?(?:^[ \t]*\2~*[ \t]*(?:\n|$)|\Z)")
CODE = re.compile(r"(?<!`)(`+)(?!`).*?(?<!`)\1(?!`)", re.DOTALL)
LINK = re.compile(
    r"!?\[(?:\\.|[^\]\\\n])*\]\(\s*"
    r"(?:<[^<>\n]*>|(?:\\.|[^()\n]|\([^()\n]*\))+)\s*\)")
AUTOLINK = re.compile(r"<https?://[^<>\s]+>")
COMMENT = re.compile(r"<!--.*?(?:-->|\Z)", re.DOTALL)
URLCHAR = r"[^\s<>\[\]\x22\x27\x60\u3000-\u303f\u3400-\u9fff\uf900-\ufaff\uff00-\uffef\U00020000-\U0003134f]"
BARE = re.compile(r"https?://" + URLCHAR + "+")
TRAILING = ".,;:!?"


def _text_spans(text, start, end, ignore):
    """Yield prose spans, excluding links, code and explicitly ignored text."""
    patterns = (CODE, LINK, AUTOLINK, COMMENT)
    protected = [m.span() for pattern in patterns
                 for m in pattern.finditer(text, start, end)]
    if ignore:
        literals = re.compile("|".join(re.escape(s) for s in ignore if s))
        protected.extend(m.span() for m in literals.finditer(text, start, end))
    cursor = start
    for begin, stop in sorted(protected):
        if begin > cursor:
            yield cursor, begin
        cursor = max(cursor, stop)
    if cursor < end:
        yield cursor, end


def _spans(body, ignore):
    cursor = 0
    for match in FENCE.finditer(body):
        yield from _text_spans(body, cursor, match.start(), ignore)
        cursor = match.end()
    yield from _text_spans(body, cursor, len(body), ignore)


def _url(value):
    # Keep balanced parentheses in paths, but not a prose closing delimiter.
    openers = []
    for index, char in enumerate(value):
        if char == "(":
            openers.append(index)
        elif char == ")":
            if not openers:
                value = value[:index]
                break
            openers.pop()
    if openers:
        value = value[:openers[0]]
    return value.rstrip(TRAILING)


def _wrap(match):
    url = _url(match.group())
    return "<" + url + ">" + match.group()[len(url):] if url else match.group()


def guarded(body, ignore=()):
    """Wrap every bare URL in prose once; never rewrite a protected span."""
    pieces, cursor = [], 0
    for begin, end in _spans(body, ignore):
        pieces.append(body[cursor:begin])
        pieces.append(BARE.sub(_wrap, body[begin:end]))
        cursor = end
    pieces.append(body[cursor:])
    return "".join(pieces)


def found(body):
    """Return bare prose URLs eligible for the same outbound guard."""
    return [_url(match.group())
            for begin, end in _spans(body, ())
            for match in BARE.finditer(body, begin, end)]
