# MiniProject 2 - 分工协议

> 3人小组，按技术栈分工，难度与工作量均衡

---

## 成员 A：云存储 + MapReduce

### 任务

| 编号 | 内容 | 对应指导书 |
|------|------|-----------|
| A-1 | 将 IoT 日志数据集上传至 S3 或阿里云 OSS | 任务 1 |
| A-2 | MapReduce 作业：按传感器类型统计事件数量 | 任务 2 - 输出 1 |
| A-3 | MapReduce 作业：按建筑统计 WARNING/ERROR 数量 | 任务 2 - 输出 2 |
| A-4 | MapReduce 作业：最活跃的 10 台设备 | 任务 2 - 输出 3 |

### 交付物

- `mapreduce/` 目录下 3 个 MR 作业的完整代码
- `mapreduce/output/` 目录下 3 份运行结果（CSV 或文本）
- 云存储截图 / bucket 信息（用于报告中说明存储位置）

### 衔接协议 → 成员 C

- **数据源**：MapReduce 代码应能直接读取本地数据集文件（与 Ray 使用同一份）
- **输出格式**：每个 MR 作业的输出保存为结构化文本文件，列名清晰，例：

```
# output1_sensor_event_count.txt
sensor_type,count
temperature,24500
motion,18100
...
```

- **运行环境记录**：在报告中说明运行环境（本地/Hadoop Docker/EMR 等）及执行命令

---

## 成员 B：Ray 并行分析

### 任务

| 编号 | 内容 | 对应指导书 |
|------|------|-----------|
| B-1 | 设计 Ray 远程任务的并行切分策略（如何分块、如何合并） | 任务 3 |
| B-2 | 实现 Ray 异常设备检测（电池低 / 重复高温 / 重复错误） | 任务 3 |
| B-3 | 搭建 Ray 运行环境（本地模式或集群模式） | 任务 3 |

### 交付物

- `ray/` 目录下完整的 Ray 分析代码
- `ray/output/` 目录下异常设备列表（格式：`device_id,building,reason`）
- Ray 环境配置说明

### 衔接协议 → 成员 C

- **输入**：读取同一份 IoT 数据集（路径约定见下方"共享数据协议"）
- **输出格式**：异常设备结果保存为：

```
# ray/output/anomaly_devices.txt
device_id,building,reason
D044,Library,low battery
D087,Science,repeated high temperature
...
```

- **运行环境记录**：在报告中说明 Ray 版本、运行模式、启动命令
- **并行证据**：代码中必须包含 `@ray.remote`，日志中需体现并行执行过程（如任务分派数量、各 worker 处理的 chunk 大小）

---

## 成员 C：对比分析 + 集成测试 + 报告统筹

### 任务

| 编号 | 内容 | 对应指导书 |
|------|------|-----------|
| C-1 | 运行 MapReduce 全部作业，验证输出正确性 | 任务 2 |
| C-2 | 运行 Ray 异常检测，验证输出正确性 | 任务 3 |
| C-3 | 记录 MapReduce 和 Ray 的运行时间，撰写对比分析 | 报告核心 |
| C-4 | 整合全部内容，编写小组报告 | 提交物 |

### 交付物

- `comparison/` 目录下对比分析数据和脚本（运行时间记录等）
- 小组报告最终版（整合三人的内容）

### 依赖

- 依赖 A 的 MapReduce 代码和输出
- 依赖 B 的 Ray 代码和输出
- 若发现问题，反馈给 A/B 修正

---

## 共享数据协议

```
data/
  Comp3006J MiniProject 2 Dataset.csv          ← 原始数据集（三人共用，不重复上传）
```

- 所有代码中引用数据集时使用 **相对路径** `data/Comp3006J MiniProject 2 Dataset.csv`（保留原始文件名）
- 数据集文件由成员 A 上传到云存储后，同步一份到本地 `data/` 目录
- **不要修改原始数据文件**

---

## 项目目录结构约定

```
CC_Proj2/
├── data/
│   └── Comp3006J MiniProject 2 Dataset.csv              # 原始数据集
├── mapreduce/
│   ├── output1_sensor_count.py   # MR 作业 1
│   ├── output2_building_alert.py # MR 作业 2
│   ├── output3_top_devices.py    # MR 作业 3
│   └── output/                   # MR 运行结果
├── ray/
│   ├── anomaly_detection.py      # Ray 异常检测主程序
│   └── output/                   # Ray 运行结果
├── comparison/
│   └── benchmark.py              # 运行时间对比脚本（可选）
└── WORK_DIVISION.md              # 本文件
```

---

## 时间线建议

| 阶段 | 时间 | 内容 |
|------|------|------|
| 第一阶段 | 前 30% | A 上传数据、搭建 MR 环境；B 搭建 Ray 环境；C 阅读数据集和指导书 |
| 第二阶段 | 中 40% | A 完成 3 个 MR 作业；B 完成 Ray 异常检测；C 同步跟进理解两端逻辑 |
| 第三阶段 | 后 30% | C 运行验证、对比分析；三人各自写报告章节；C 整合最终报告 |

---

## 三人交叉确认清单

- [ ] 数据集一致性：MR 和 Ray 使用完全相同的原始文件
- [ ] MR 输出 1-3 数值合理，与指导书示例量级一致
- [ ] Ray 异常检测结果格式正确（device_id, building, reason）
- [ ] Ray 代码包含 `@ray.remote`，日志体现并行处理
- [ ] 运行环境记录完整（MR 端和 Ray 端各自记录）
- [ ] 报告匿名化（使用 Member A/B/C，不出现姓名学号）
