"""Filename matching with shell patterns.

fnmatch(FILENAME, PATTERN) matches according to the local convention.
fnmatchcase(FILENAME, PATTERN) always takes case in account.

The functions operate by translating the pattern into a regular
expression.  They cache the compiled regular expressions for speed.

The function translate(PATTERN) returns a regular expression
corresponding to PATTERN.  (It does not compile it.)
"""

"""Compared with the standard library, syntax '{seq1,seq2}' is supported"""

import functools
import io
import os
import re
from typing import Callable, List, Match, Optional


def _normalize_path(path: str) -> str:
    """Normalize a local filename or pattern for the glob matcher.

    :param path: A local filename or glob pattern.
    :returns: The case-normalized spelling with forward slash separators.
    """
    return os.path.normcase(path).replace(os.sep, "/")


def fnmatch(name: str, pat: str) -> bool:
    """Test whether FILENAME matches PATTERN.

    Patterns are Unix shell style:

    *               matches any characters but '/'
    **              matches everything
    ?               matches any single character
    [seq]           matches any character in seq
    [!seq]          matches any char not in seq
    {seq1,seq2}     matches seq1 or seq2

    An initial period in FILENAME is not special.
    Both FILENAME and PATTERN are first case-normalized
    if the operating system requires it.
    If you don't want this, use fnmatchcase(FILENAME, PATTERN).
    """
    return fnmatchcase(_normalize_path(name), _normalize_path(pat))


def fnmatchcase(name: str, pat: str) -> bool:
    """Test whether FILENAME matches PATTERN, including case.

    This is a version of fnmatch() which doesn't case-normalize
    its arguments.
    """
    match = _compile_pattern(pat)
    return match(name) is not None


@functools.lru_cache(maxsize=256, typed=True)
def _compile_pattern(pat: str) -> Callable[[str], Optional[Match[str]]]:
    res = translate(pat)
    return re.compile(res).match


def filter(names: List[str], pat: str) -> List[str]:
    """Return the subset of the list NAMES that match PAT."""
    result = []
    match = _compile_pattern(_normalize_path(pat))
    for name in names:
        if match(_normalize_path(name)):
            result.append(name)
    return result


def _compat(res: str) -> str:
    return r"(?s:%s)\Z" % res


def _translate(pat: str, match_curly: bool) -> str:
    i, n = 0, len(pat)
    buf = io.StringIO()
    while i < n:
        c = pat[i]
        i = i + 1
        if c == "*":
            j = i
            while j < n and pat[j] == "*":
                j = j + 1
            if j > i:
                if (j < n and pat[j] == "/") and (i <= 1 or pat[i - 2] == "/"):
                    # hit /**/ instead of /seq**/
                    j = j + 1
                    buf.write(r"(.*/)?")
                else:
                    buf.write(r".*")
            else:
                buf.write(r"[^/]*")
            i = j
        elif c == "?":
            buf.write(r".")
        elif c == "[":
            j = i
            if j < n and pat[j] == "!":
                j = j + 1
            if j < n and pat[j] == "]":
                j = j + 1
            while j < n and pat[j] != "]":
                j = j + 1
            if j >= n:
                buf.write(r"\[")
            else:
                stuff = pat[i:j].replace("\\", r"\\")
                i = j + 1
                if stuff[0] == "!":
                    stuff = r"^" + stuff[1:]
                elif stuff[0] == "^":
                    stuff = "\\" + stuff
                buf.write(r"[%s]" % stuff)
        elif match_curly and c == "{":
            j = i
            if j < n and pat[j] == "}":
                j = j + 1
            while j < n and pat[j] != "}":
                j = j + 1
            if j >= n:
                buf.write(r"\{")
            else:
                stuff = pat[i:j].replace("\\", r"\\")
                stuff = r"|".join(_translate(part, False) for part in stuff.split(","))
                buf.write(r"(%s)" % stuff)
                i = j + 1
        else:
            buf.write(re.escape(c))
    return buf.getvalue()


def translate(pat: str) -> str:
    """Translate a shell PATTERN to a regular expression.

    There is no way to quote meta-characters.
    """

    return _compat(_translate(pat, True))
