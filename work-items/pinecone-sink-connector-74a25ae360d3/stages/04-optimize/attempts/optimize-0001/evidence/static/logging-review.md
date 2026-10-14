# Java 异常日志审阅

使用 JavaParser 3.26.2 对 15 个生产 Java 文件执行 AST 审计，检查 catch 内 logger 调用的末位实参（包括 cast 与 Object[] 最后元素）。8 个异常 logger 调用均携带完整 Throwable；没有使用 getMessage() 代替堆栈，也没有 logger 表达式直接读取 API key、OpenAI key 或记录值/embedding payload。

唯一不附 Throwable 的 catch 日志位于 VectorConverter.getVectorId：缺失 id 的 DataException 按原始行为生成 UUID，属于明确预期的控制流回退；已有行为与新单元测试均确认该回退正常。保留其安全固定文案。

本次生产日志调用本身没有变化。SDK 初始化、动态探针和单元测试只使用 synthetic fixture-only 凭据；没有调用外部服务。日志审计的 AST 程序、命令及完整结果均保存于 LoggingAudit.java、check_logging.py、logging-audit.log。
