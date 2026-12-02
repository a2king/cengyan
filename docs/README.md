# 文档索引

## 快速入口

- [GQL 与层岩扩展总览](gql/00-和标准相比.md)
- [多跳路径聚合与逐跳剪枝](gql/07-多跳和过程.md#固定起点的逐跳剪枝)
- [批量导入](bulk-import.md)
- [分布式实体计数与升级说明](distributed-count-store.md)
- [多机器存储与独立计算集群方案](distributed-architecture.md)
- [dev1.0.0 分布式实现进度](distributed-implementation-status.md)
- [Linux 部署（单节点和多节点）](linux-cluster-deployment.md)
- [性能测试记录](perf-report.md)
- [标准与扩展边界](gql/09-标准与扩展边界.md)
- [后续改造路线图](gql/10-改造路线图.md)

## GQL 文档顺序

1. [名字和字面量](gql/01-名字和字面量.md)
2. [图和类型](gql/02-图和类型.md)
3. [插入](gql/03-插入.md)
4. [查询](gql/04-查询.md)
5. [表达式](gql/05-表达式.md)
6. [修改和删除](gql/06-修改和删除.md)
7. [多跳和过程](gql/07-多跳和过程.md)
8. [索引](gql/08-索引.md)

## 约定

- 标准 GQL 子集、层岩扩展和执行策略分开描述；
- `COMMENT` 是 Schema 元数据扩展，不是普通解析阶段注释；
- `bulkInsert` 是 JSON 导入协议，不是 GQL 文本语句；
- 当前使用 Storage/Compute 角色配置，资源额度按角色校验为有限正数；旧单机配置和执行器已移除；
- 网络 `execute` 一次执行一条语句，Studio 和 Python 文件执行器可以顺序发送多条语句。
