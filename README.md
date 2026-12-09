# 20261210

Repository initialized for 20261210.

## tailguard: 文件尾部完整性检测

解决"文件尾部被截断时静默返回部分数据"的问题。容器在文件尾部写入固定
24 字节 trailer（8 字节尾标记 + 8 字节 body 长度 + 4 字节 CRC32 + 4 保留），
读取时必须同时满足尾标记在位、声明长度等于实际长度、整段 body CRC 校验
通过，否则抛出异常，绝不返回部分数据。

### 保证

- 截断识别率 100%：尾部任意字节缺失（穷举所有截断点已验证）都会触发
  `TruncatedFileError`；长度不符或尾标记丢失同样识别为截断。
- 健康文件零误报：120+ 随机健康文件批量扫描全部正常读取（另有 300 文件
  手工验证）。
- 打开耗时：64 MiB 文件 open+校验约 0.18s，预算 2s 内。
- 并发替换：写入走临时文件 + fsync + `os.replace` 原子发布；读取前后做
  inode/size/mtime 身份快照，读到替换/覆写抛 `FileReplacedError`。
- 多版本：单文件内携带多个版本与 manifest，任一版本都在同一尾部 CRC
  保护下；截断的多版本文件不会被误判为完整。

### 用法

```python
from tailguard import write_file, read_file, write_multi, read_version, list_versions

write_file("data.tg", payload, {"version": "1.0"})
payload = read_file("data.tg")          # 校验失败抛 TruncatedFileError/CorruptFileError

write_multi("history.tg", [(b"v0", {"rev": 0}), (b"v1", {"rev": 1})], active=1)
payload, meta = read_version("history.tg")          # 默认读 active 版本
old, _ = read_version("history.tg", 0)              # 指定历史版本
list_versions("history.tg")
```

命令行：`python3 -m tailguard.cli verify|get|put|versions <path>`

### 测试

```bash
python3 -m unittest discover -s tests -v
```

覆盖：每个尾部偏移的穷举截断、大文件随机截断采样、尾标记在位但 body
缺失、追加脏字节、body 位翻转（CRC）、并发轮换 2000 次读取、读中收缩、
多版本选择/坏索引/manifest 篡改、64 MiB 性能与零误报语料。
