# 实验四：串行与 Spark 并行频繁项集挖掘

## 已验证结果

- 固定随机种子 20261208，10,000 条合成购物篮事务，10 种商品，最小支持计数 2000（20%）。
- 串行与 Spark 均输出 20 个频繁项集。
- 独立 Python itertools.combinations 校验器的输出也完全一致。
- 边界集包含重复商品、空行、单商品；5 条非空事务，阈值 2，输出 3 项，三方一致。
- Spark 在单机伪分布式 YARN 上执行，4 个输入分区、4 个聚合分区、1 个 Executor、2 个核心。

## 算法

逐事务枚举全部非空商品子集，统计包含该子集的事务数，筛选 count >= minCount。事务内先去重，项集内字典序排序。串行使用 TreeMap；Spark 使用 flatMapToPair 与 reduceByKey。最终按项集字典序输出整数支持计数，避免浮点数比较问题。

这是一种完整子集枚举计数法，不是 Apriori 或 FP-Growth。每条事务的枚举量随长度指数增长，代码限制最多20种商品；当前合成事务最多8种商品，适合本实验，不适合宽事务大规模生产数据。

## 文件

- `src/Mining.java`：同一源文件包含独立串行执行路径与 Spark 并行执行路径。串行分支不创建 SparkContext、不启动线程或 YARN 作业。
- `prepare.py`：数据生成与独立正确性校验。
- `run.sh`：编译、上传 HDFS、执行两组对比并检查哈希。
- `data/`：实际输入数据。
- `results/`：串行、Spark、Python 三方结果。
- `logs/`：实际运行日志。

## 复现

将本目录放到 Ubuntu 的 `~/experiment4`，沿用 `/usr/local/hadoop` 和 `~/software/spark-3.5.9-bin-hadoop3`，安装 Java 11，启动 HDFS 和 YARN 后执行 `bash run.sh`。

首次运行要求 results 中的 `*-serial.txt` 以及 HDFS `/user/baiye/experiment4/*_spark1` 输出目录不存在。交付包包含已验证结果，复现前应另行备份 results 并为输出选择新路径，不要删除旧实验数据。已有目录会导致程序拒绝覆盖。

YARN 分配额度1536 MB；AM256 MB+128 MB overhead（按256 MB单位取整到512 MB）；Executor512 MB+384 MB overhead（取整到1024 MB）。Driver使用512 MB堆并在客户端运行。

## 测量限制

计时使用各程序main方法内的System.nanoTime，包含该模式的读入、计算和输出；Spark还包含SparkContext启动与结束。主数据单次串行0.216秒、Spark23.137秒。没有多次重复、预热或大规模基准，不能据此推断普遍性能。实验目的是并行实现与结果完全一致。

个人信息、报告仓库链接等待填写。本包不包含 SSH 私钥或登录信息。
