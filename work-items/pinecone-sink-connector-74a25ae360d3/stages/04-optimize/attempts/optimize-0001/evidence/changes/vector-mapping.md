# 向量转换对照

原始字节码证据见工作项 `stages/02-evaluate/attempts/evaluate-0001/evidence/static/VectorConverter.txt`。
原 `extractVectorFromString` 在偏移 0 初始化空记录，在 26–55 对启用 embedding 的解析异常记录通用警告后继续。
未启用 embedding 时仍抛出原有 DataException。警告不包含解析异常或原记录内容。

原 `extractVectorsFromMap` 在偏移 126 将 metadata 转成 Map，原字符串路径在偏移 190 使用同样的接口。
生成工程曾强制转换成 HashMap。定向探针在改动前的改写 ZIP 上分别重现 DataException 和 ClassCastException，
改动后的 ZIP 在相同探针下通过。
