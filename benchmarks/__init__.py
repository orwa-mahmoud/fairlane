"""Measures Fairlane on a database set aside for it. Run ``python -m benchmarks --help``.

The benchmarks use the same database targets as the tests.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "tests"))
