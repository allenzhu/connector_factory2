# 依赖收敛

初始依赖分析显示 `HttpWriterImpl` 与 `WriterUtil` 直接使用 `javax.annotation.Nullable`，但 `jsr305` 只由 Guava 传递提供。已在根 POM 声明 `jsr305.version: 3.0.2`，并在 connector 模块加入显式 `com.google.code.findbugs:jsr305` 依赖。最终 `dependency:tree` 与 `dependency:analyze -DignoreNonCompile=true` 均以退出码 0 完成。

`commons-net`、`commons-codec` 和 `jackson-annotations` 仍保留为原分发依赖。dependency:analyze 将它们标为未直接引用，但它们存在于 Magic 生成的原始运行时分发集合中，移除会改变插件包内容，故本次不删除；该观察已保留在最终依赖分析日志中。
