"""Harness Core 抛出的领域错误。"""


class HarnessError(Exception):
    """可预期的 Harness 失败的基类。"""


class ContractError(HarnessError):
    """持久化文件或阶段结果违反契约。"""


class DownloadError(HarnessError):
    """源归档无法下载或校验。"""


class ArchiveError(HarnessError):
    """源归档不是可读取的 ZIP 归档。"""


class PrerequisiteError(HarnessError):
    """阶段缺少必需的成功前置阶段。"""


class AttemptError(HarnessError):
    """无法创建或提交 attempt。"""
