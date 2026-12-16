"""Tools for maintainers. They are not part of the package.

The release rehearsal uses the same database targets as the tests.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "tests"))
