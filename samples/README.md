# v1 存量样本

在独立服务中用固定时钟完成真实 HTTP 写入。正常目录含两个租户的真实修订日志和 east 的两个观察文件。east 先发布环境和应用有效材料，再以相同值更换获胜来源，最后撤销到环境层。一个客户端已经确认首版，另一个仍持有第二版 offer。west 独立发布了自己的值。

正常与 interrupted 样本中的观察记录都未发生绑定切换，因此不含 rebinds 字段；切换后写出的记录会额外带有 rebinds 回执数组。

interrupted 是相同目录的副本，额外追加一次真实写入的最后一帧，截去 CRC 的最后三个字节。另保存一个同名义观察替换的临时文件。恢复该副本后应得到四条完整修订记录，随后实际重放第二版 offer、确认并获取当前第三版。测试会用普通提交继续写入新修订。

```bash
bash scripts/build.sh
bash scripts/samples.sh /tmp/configloom-regenerated
diff -r samples/v1 /tmp/configloom-regenerated
java -cp build/configloom.jar configloom.StorageMain verify config/server.properties samples/v1/interrupted
```

样本目录是只读交付材料。要用代理启动恢复或续写，应复制到新的数据目录，并将配置的 data.dir 指向副本。
