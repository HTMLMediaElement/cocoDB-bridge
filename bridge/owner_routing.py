"""Deterministic Router overrides, shared by SA intake and Owner start."""

import os
import re

OWNER_MODES = frozenset({"single_neon", "dual_opus_neon", "single_opus"})
CHOICES = {"neon": "single_neon", "dual": "dual_opus_neon", "opus-only": "single_opus"}


def select_owner_mode(labels=(), comment_text="", complexity="complex",
                      comment_author=None, allowed_author=None):
    expected = (allowed_author or os.environ.get("COCODB_HUMAN") or "oodavy41").strip().lower()
    author = comment_author.strip().lower() if isinstance(comment_author, str) else ""
    if comment_text and author and author == expected:
        commands = re.findall(r"(?m)^\s*/owner\s+(neon|dual|opus-only)\s*$", comment_text)
        if commands:
            return CHOICES[commands[-1]]
    names = {value.get("name") if isinstance(value, dict) else value for value in labels}
    for label, mode in (("owner:opus-only", "single_opus"), ("owner:opus", "dual_opus_neon"),
                        ("owner:neon", "single_neon")):
        if label in names:
            return mode
    return "single_neon" if complexity == "simple" else "dual_opus_neon"
