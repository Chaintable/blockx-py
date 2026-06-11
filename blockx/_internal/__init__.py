"""blockx 内部实现（用户不应 import）。

bundle 回填的管道：iceberg 解析、Phase 2 spark 预过滤（提交 + SQL 生成 + operator→SQL）、
以及上传到 EMR 执行的 spark runner 脚本。公开 API 一律从顶层 ``blockx`` 包导出。
"""
