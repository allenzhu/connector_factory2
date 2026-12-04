# 格式归一化

使用 Magic 固定的 OpenRewrite 6.46.1 recipe 和 `io.automq.magic.MagicFormatting` style，dry-run 首次定位 `WriterUtil` 与 `HttpWriterImpl` 的两处 try-with-resources 缩进残留，随后用 `runNoFork` 应用局部修复。最终 dry-run 无待应用 patch；Java 行宽、尾随空白、旧包名和反编译注释审计均通过。
