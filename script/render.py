#!/usr/bin/env python3
"""Fills ${NAME} placeholders in a template from the environment, and fails
on any placeholder that is not set, where envsubst would leave it empty."""
import os
import re
import sys

text = sys.stdin.read()
missing = sorted({m for m in re.findall(r"\$\{([A-Z_]+)\}", text) if m not in os.environ})
if missing:
    sys.exit("unset template variables: " + ", ".join(missing))
sys.stdout.write(re.sub(r"\$\{([A-Z_]+)\}", lambda m: os.environ[m.group(1)], text))
