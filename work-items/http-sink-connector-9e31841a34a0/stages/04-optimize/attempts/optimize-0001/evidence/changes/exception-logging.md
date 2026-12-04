# 异常日志

`ReporterAdminClient` 的四个异常日志调用原先把 `ExecutionException` 作为 `(Object) e` 传入，可能无法保留完整堆栈。本次仅将最终参数改为 `(Throwable) e`，没有改变异常分支或请求行为；静态日志审计确认没有 `logger(...getMessage())` 形式。
