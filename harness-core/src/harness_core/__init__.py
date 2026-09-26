"""连接器阶段共用的持久化和执行基础能力。"""

from .core import HarnessCore
from .models import ResultStatus

__all__ = ["HarnessCore", "ResultStatus"]
