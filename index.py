"""Vercel entry point: every request goes through this file."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "api"))

from studyzone_backend import Handler, load_curriculum  # noqa: E402

try:
    load_curriculum()
except Exception as e:
    print("curriculum load failed:", e, file=sys.stderr)


class handler(Handler):
    pass
