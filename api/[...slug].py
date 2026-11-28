"""Vercel entry point: Vercel runs this file's `handler` class for every request."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from studyzone_backend import Handler, load_curriculum  # noqa: E402

try:
    load_curriculum()
except Exception as e:  # keep the function alive; errors show up in the logs
    print("curriculum load failed:", e, file=sys.stderr)


class handler(Handler):
    pass
