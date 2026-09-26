#!/usr/bin/env python3
"""connector-init Skill 的仓库本地入口包装器。"""

from __future__ import annotations

import sys
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
PACKAGE_ROOT = REPOSITORY_ROOT / "harness-core" / "src"
sys.path.insert(0, str(PACKAGE_ROOT))

from harness_core.cli import main  # noqa: E402


if __name__ == "__main__":
    main()
