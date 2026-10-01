"""本地 ``harness`` 命令行入口。"""

from __future__ import annotations

import json
from pathlib import Path
from typing import List, Optional

import typer

from .core import HarnessCore
from .downloader import download_source
from .errors import HarnessError
from .init_stage import execute_init
from .models import ResultStatus


app = typer.Typer(
    no_args_is_help=True,
    add_completion=False,
    help="连接器插件改写 Harness 的阶段执行命令。",
)
stage_app = typer.Typer(
    no_args_is_help=True,
    add_completion=False,
    help="按阶段创建任务并执行连接器插件改写流程。",
)
app.add_typer(stage_app, name="stage")


STAGE_DISPLAY_NAMES = {
    "init": "初始化",
    "evaluate": "评估",
    "magic": "源码恢复",
    "optimize": "优化",
    "e2e": "端到端测试",
    "publish": "发布",
}


@app.command("init")
def init_command(
    name: str = typer.Option(..., "--name", help="连接器显示名称。"),
    zip_uri: str = typer.Option(..., "--zip", help="源 ZIP 的 HTTP(S) URI。"),
    document: Optional[List[str]] = typer.Option(None, "--document", help="补充文档 URI。"),
    version: Optional[str] = typer.Option(None, "--version", help="人工确认的版本覆盖值。"),
    work_root: Path = typer.Option(Path("work-items"), "--work-root", help="工作项根目录。"),
    trigger_mode: str = typer.Option("manual", "--trigger-mode", help="attempt 触发模式。"),
    requested_by: str = typer.Option("user", "--requested-by", help="attempt 请求方。"),
    json_output: bool = typer.Option(False, "--json", help="输出机器可读的摘要。"),
) -> None:
    """创建或定位工作项，并执行一次初始化尝试。"""

    try:
        download = download_source(zip_uri)
    except (HarnessError, OSError, ValueError) as exc:
        _emit_error(str(exc), json_output)
        raise typer.Exit(code=2)

    try:
        core = HarnessCore(work_root)
        work_item, created = core.create_or_locate_work_item(name, download, document or [])
        task = core.prepare_attempt(
            work_item.work_item_id,
            "init",
            trigger={"mode": trigger_mode, "requested_by": requested_by},
        )
        result = execute_init(core, task, download, manual_version=version)
    except (HarnessError, OSError, ValueError) as exc:
        _emit_error(str(exc), json_output)
        raise typer.Exit(code=1)
    finally:
        download.temporary_path.unlink(missing_ok=True)

    payload = {
        "work_item_id": work_item.work_item_id,
        "attempt_id": result.attempt_id,
        "status": result.status.value,
        "created_work_item": created,
        "summary": result.summary,
        "work_item_path": str(core.paths.work_item_dir(work_item.work_item_id)),
    }
    if json_output:
        typer.echo(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        typer.echo(f"工作项 ID: {payload['work_item_id']}")
        typer.echo(f"尝试 ID: {payload['attempt_id']}")
        typer.echo(f"状态: {payload['status']}")
        typer.echo(f"摘要: {payload['summary']}")
        typer.echo(f"路径: {payload['work_item_path']}")

    if result.status == ResultStatus.NEEDS_HUMAN:
        raise typer.Exit(code=2)
    if result.status in {ResultStatus.FAILED, ResultStatus.UNSUPPORTED}:
        raise typer.Exit(code=1)


@stage_app.command("prepare")
def prepare_stage_command(
    work_item: str = typer.Option(..., "--work-item", help="工作项 ID。"),
    stage: str = typer.Option(..., "--stage", help="阶段名称。"),
    work_root: Path = typer.Option(Path("work-items"), "--work-root", help="工作项根目录。"),
) -> None:
    """为人工触发的阶段创建任务，但不执行阶段。"""

    try:
        task = HarnessCore(work_root).prepare_attempt(work_item, stage)
    except (HarnessError, OSError) as exc:
        _emit_error(str(exc), False)
        raise typer.Exit(code=1)
    typer.echo(f"任务文件: {task.paths.attempt}/task.yaml")
    typer.echo(f"尝试 ID: {task.attempt_id}")


@app.command("status")
def status_command(
    work_item: str = typer.Option(..., "--work-item", help="工作项 ID。"),
    work_root: Path = typer.Option(Path("work-items"), "--work-root", help="工作项根目录。"),
    json_output: bool = typer.Option(False, "--json", help="输出完整的机器可读状态。"),
) -> None:
    """打印当前工作项和流水线状态。"""

    try:
        payload = HarnessCore(work_root).status(work_item)
    except (HarnessError, OSError, ValueError) as exc:
        _emit_error(str(exc), json_output)
        raise typer.Exit(code=1)
    if json_output:
        typer.echo(json.dumps(payload, ensure_ascii=False, indent=2, default=str))
    else:
        work_item_data = payload["work_item"]
        pipeline_data = payload["pipeline"]
        typer.echo(f"工作项 ID: {work_item_data['work_item_id']}")
        typer.echo(f"连接器: {work_item_data['connector']['name']}")
        typer.echo(f"版本: {work_item_data['connector']['version']}")
        for stage_name, stage_data in pipeline_data["stages"].items():
            display_name = STAGE_DISPLAY_NAMES.get(stage_name, stage_name)
            typer.echo(f"{display_name}: {stage_data['status'] or '未执行'}")


def _emit_error(message: str, json_output: bool) -> None:
    if json_output:
        typer.echo(json.dumps({"error": message}, ensure_ascii=False), err=True)
    else:
        typer.echo(f"错误: {message}", err=True)


def main() -> None:
    app()
