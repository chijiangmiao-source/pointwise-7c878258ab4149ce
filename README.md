# sample_walk — 样品库本地账

纯 Python 标准库实现的本地持久化样品台账，满足大批量存样、只读最近样查询、
按请求号领样/归还、崩溃一致性与严格的冷启动内存/IO 约束。

## 接口

```python
from sample_walk import open_store

st = open_store(path)                 # 打开（不存在则创建）本地数据目录
st.apply(changes)                     # 批量登记：{id: (kind, x, y)} 或 {id: None}
st.nearest(kind, x, y)                # 只读最近可用样编号，无则 None
st.take(token, kind, x, y)            # 按请求号领走最近可用样，返回编号或 None
st.return_sample(token)               # 持原请求号归还
st.lookup(token)                      # 查请求最终记录（dict 或 None）
st.compact()                          # 整理：重建快照、索引并截断 WAL
st.close()
```

- 距离为曼哈顿距离 `|dx| + |dy|`；等距取**编号较小**者，方向不同也按编号裁决。
- 已领样在归还前不参与 `nearest`/`take`。
- 同号同参重发 `take` 返回原裁决；同号改参抛 `ValueError`（冲突）。
- 别号无权归还在借样品；未知号归还抛 `ValueError`。
- 被领样不得改坐标/类别，含该样的整批 `apply` 被整体拒绝（无部分生效）。
- 非法输入、冲突一律 `ValueError`。坐标限定 ±1,000,000,000。

## 存储结构（数据目录内）

- `samples.<epoch>.dat`：定长 32 字节样品记录，按 id 全局有序，mmap 只读、
  按需分页，二分定位。
- `index.<epoch>.dat`：每类一棵分页 BVH。把 `(x,y)` 变换到 `(u=x+y, v=x-y)`，
  曼哈顿距离即切比雪夫距离，分支定界做精确最近邻；Morton 序填充满容量叶子，
  自底向上按固定扇出建树，包围盒低重叠、剪枝高效。
- `held.<epoch>.dat`：在借位图，4 KiB 页按需读取，冷查询不必加载完整台账即可
  排除在借样。
- `tokens.<epoch>.dat`：请求号台账（裁决、参数、状态），仅 take/lookup 时懒加载。
- `wal.log`：CRC 保护的帧日志（apply/take/return），分组提交；崩溃后重放，
  遇到损坏/截断帧即停并截断撕裂尾部。
- `manifest.json`：原子替换，指向当前 epoch 的各文件。

## 崩溃安全

- WAL 每帧带 CRC，重放只接受完整且校验通过的前缀；强停产生的半帧被丢弃。
- compact 先写 `tmp.*` 临时文件并 fsync，再原子替换、最后更新 manifest，
  旧 epoch 文件在 manifest 切换后才删除；中途强停可重开至一致状态，
  已确认请求保留，在借状态与可领性完全吻合。

## 约束达成

- 预置 150 万样品，其中 30 万同属一类（密集分布），其余稀疏分布于 ±1e9。
- 10 万次零散移位/领样/归还。
- 冷查询：每次独立「打开→出结果」，数据文件缺页读取 ≤ 1 MiB；峰值 RSS ≤ 96 MiB。
- 两工位经 `flock` 串行化，可独立并发领样且不会重复分配同一样品。每个写操作
  在释放锁前把 WAL 帧 `flush` 到页缓存（对其他进程可见），`fsync` 仍按分组提交
  阈值与 `close()` 触发；已打开的进程在每次操作前检测 manifest epoch 与 WAL 增长，
  自动重放新帧或切换到新 compact 世代。

## 测试

- `python3 -B tests/run_verify.py`：功能、边界、撕裂 WAL、多进程、随机对照
  （暴力参照模型，8 个种子）回归，失败即非零退出。
- `python3 -B tests/scale_test.py`：全规模演示，含 100 次**独立进程**冷查计量、
  两独立进程并发领样、写入/整理两种强停恢复。

冷查计量：mmap 缺页不经过 `read()`，因此通过 `/proc/self/pagemap` 统计数据文件
映射实际驻留的 4 KiB 页数（含内核预读），这才是真实磁盘读取量；峰值 RSS 取
`/proc/self/status` 的 `VmHWM`（exec 后重置，只反映冷查进程自身）。

辅助剖析脚本（非回归用）：`tests/_probe.py`（全规模延迟/内存）、
`tests/_memprobe.py`（构建期 RSS 归因）。
