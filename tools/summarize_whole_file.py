"""Render the measured result; do not substitute earlier process histograms."""
from pathlib import Path
import hashlib,json,statistics
repo=Path(__file__).resolve().parents[1]
root=repo/'validation/20261028-whole-file';primary=root/'run-d';cost=root/'cost-a'
assert json.loads((primary/'status.json').read_text())['state']=='completed'
assert json.loads((cost/'status.json').read_text())['state']=='completed'
r=json.loads((cost/'results.json').read_text())
baseline=[x for n,x in r.items() if n.startswith('baseline')]
modified=[x for n,x in r.items() if n.startswith('compact')]
def median(xs):return statistics.median(xs)
def report(x,tag):return next(s for s in x['reports'] if s['tag']==tag)
before=report(r['compact-1'],'before_three_layer_compaction');after=report(r['compact-1'],'after_three_layer_compaction')
source=json.loads((primary/'production-source-sha256.json').read_text())
compiled=[n for n in source if n.endswith(('.cpp','.cc','.h')) or n=='CMakeLists.txt']
assert all(hashlib.sha256((repo/n).read_bytes()).hexdigest()==source[n] for n in compiled)
metrics={}
for label,extract in [('写阶段总计（含最终屏障及整理）',lambda x:x['write_seconds']),('热BFS（第二轮）',lambda x:x['bfs_times'][1]),('热SSSP（第二轮）',lambda x:x['sssp_times'][1])]:
    a=median([extract(x) for x in baseline]);b=median([extract(x) for x in modified]);metrics[label]=(a,b,(b/a-1)*100)
lines=['# 三层整文件直达 L4：本地 WSL 实验结果','',
'2026-10-28。基于 `zjh-SVdemo-7` 的统计版 DB4 `e26c7438bcb018b131ce52dccd3e692abb18f94f`，本次新增默认关闭的 `--three_layer_file_compaction`，并修复该布局回归暴露的读取问题。测试包含未提交新代码，精确文件 SHA、源码归档、补丁、二进制及命令在 validation 中；当前144个参与构建的源码/头文件及CMake文件与完成回归的归档逐字节一致。','',
'## 直接结论','',
'本次三个公平计时实验中，三层及以上和恰好两层均降为0，全部65536个小度点变成L4一处有效邻接。并非只搬了三层顶点自己的边：每次全部76份SST都被候选覆盖并参加合并，输入4194304条、输出4194304条，输出70份SST，L1/L2/L3清空。因此本数据上实际退化为全图整理，不能把结果解释成小范围维护。','',
'定向夹具同时验证了不覆盖全库时的情形：只选1个L1、1个L2、1个L3、1个L4，输入中一个未触发顶点也被移动；两个原两层小度点仍为两层，共4/10条小度索引记录（40%），三层及以上为0。主实验两层为0不是代码硬删了两层索引。','',
'## 同一个进程内整理前后','',
'取公平计时 `cost-a/compact-1`，不能拿另一个进程的直方图当作它的整理前切面。小度点全部为互异边、无删除，每点64条；此样本才可将记录占比称为全体输入边占比。','',
'| 有效邻接层数 | 整理前顶点数 | 整理前记录数 | 整理前记录占比 | 整理后顶点数 | 整理后记录占比 |',
'|---|---:|---:|---:|---:|---:|']
for i in range(1,5):
    a=before['by_layer_count'][i];b=after['by_layer_count'][i]
    lines.append(f"| {i} | {a['vertices']:,} | {a['indexed_records']:,} | {100*a['record_fraction_indexed_small']:.4f}% | {b['vertices']:,} | {100*b['record_fraction_indexed_small']:.4f}% |")
lines+=['',f"三层及以上：{before['at_least_three']['vertices']:,}点、{before['at_least_three']['indexed_records']:,}条（{100*before['at_least_three']['record_fraction_indexed_small']:.4f}%），变为0。有效邻接范围 {before['effective_ranges']:,} → {after['effective_ranges']:,}。",'',
'| 整理组 | 触发顶点 | 输入L1/L2/L3/L4文件 | 输出文件 | 输入/输出记录 | 整理阶段秒数 |',
'|---|---:|---|---:|---|---:|']
for n,x in r.items():
    if not n.startswith('compact'):continue
    p=x['phase'][0]
    lines.append(f"| {n} | {p['trigger_vertices']:,} | {p['input_files']} | {p['output_files']} | {p['input_records']:,}/{p['output_records']:,} | {p['seconds']:.6f} |")
lines+=['',
'目标固定L4；触发所有至少3层的顶点，非只检查L1+L2+L3。完整SST去重成批处理，目标L4重叠范围闭包；未被选中的上层邻接保留。本次输出正文/索引/属性文件共75,633,268 B，首个整理组输入共77,195,176 B（减少约2.02%，主要是索引数量差异）。这些是文件字节，不是设备物理I/O。','',
'## 公平成本对照','',
'原统计版DB4与实验版使用完全相同的删除/版本读取修复；对照补丁为 `run-d/baseline-reader-repair.patch`。原驱动最后的L0屏障位于算法前、写计时外，本轮另建 `cost-a` 对照，将对照组同一屏障也计入写阶段（`baseline-sealed-timing.patch`）。实验组的完整调用含等待、最终屏障、索引扫描、文件规划、输出、fsync、清单及索引发布、旧文件回收，全部加入写阶段。`run-d` 的原始写计时不作为公平成本结论。','',
'各3次，顺序baseline/compact/compact/baseline/baseline/compact；每进程两轮BFS/SSSP，表取进程间中位数，热算法仅取各进程第二轮。无冷缓存控制。','',
'| 指标（秒） | DB4＋共同读修复 | 整文件直达L4＋共同读修复 | 相对变化 |','|---|---:|---:|---:|']
for label,(a,b,c) in metrics.items():lines.append(f'| {label} | {a:.6f} | {b:.6f} | {c:+.2f}% |')
lines+=['',
f"整理调用中位数 {median([x['phase'][0]['seconds'] for x in modified]):.6f}s。写阶段原始范围：对照 {min(x['write_seconds'] for x in baseline):.5f}～{max(x['write_seconds'] for x in baseline):.5f}s，整理 {min(x['write_seconds'] for x in modified):.5f}～{max(x['write_seconds'] for x in modified):.5f}s；整理第三次明显变慢，全部保留，没有剔除。三个样本仅支持本地热读观察，不证明大图、冷读或在线写入的普遍加速。",'',
'## 正确性与运行范围','',
'- `run-d`生产容量构建成功，CTest 9/9通过；额外独立删除时间映射回归通过。定向夹具覆盖二进制属性、150000 B属性、历史快照、marker、不相关两层保留、重复执行和正常重开。',
'- 输出写完但未提交清单、清单已提交但内存索引未发布两个位置主动终止，退出86符合预期；重开分别读取旧集合和新集合，属性及邻接验证通过。没有把这些预期非零退出当作意外失败。',
'- 独立全输入oracle检查65536个点的全部4194304条邻接及属性，错误0，整理前后记录守恒；独立进程也检查重复整理无候选。',
'- `run-d`7个驱动进程及`cost-a`6个进程均退出0；每进程阶段点读0/100失败、两轮BFS和193752、两轮SSSP和1099154，符合输入独立参考。',
'- 生产64MiB、层比例10另外验证：该小数据集没有三层候选，L1仍2文件，没有输出新整理SST。压力测试仅隔离副本改1MiB、层比例2（L1/L2/L3阈值4/8/16），源分支配置未改。',
'- WSL Ubuntu/ext4、GCC15 Release，CPU0/1、2算法线程、1前台写线程、4MemTable、1subcompaction、large_vertex1000、reserve_node4、随机输入seed42。数据SHA256 `80f9aa10e26b7fca5e435a6e30bf76f57e19958e8b2218e85af8ca3d801afbde`。',
'- 这次为停读停写的写后阶段，不是在线调度。独立删除时间表沿用DB4既有持久化边界，当前只验证运行中重映射；崩溃/重开覆盖marker和版本，不声称修复其独立删除时间表持久化。也未验证终端阶段后继续写入或持有跨阶段读者。','',
'## 失败现场及证据','',
'A：初版映射释放const类型编译错误；B：人工夹具将初始层号-1按无符号取max导致邻接不可见；C：修正夹具后暴露原读路径删除标记固定跳两条、漏掉下一邻居。各次日志和状态保留。D：修正读路径，并将同样修复应用于对照，完成全部回归和初次实验。cost-a：统一最后L0屏障计时，复用D已验证整理二进制，完整保留三个对照/三个整理进程。','',
'主要证据目录：`validation/20261028-whole-file/run-d/` 与 `cost-a/`。完整构建日志、源码压缩包及数据库现场在本地保留；推送保留核心报告、原始测试日志、退出码、输入和源码/二进制校验和、补丁及逐进程分布。执行工具：`tools/local_whole_file_validation.py`、`tools/local_whole_file_cost.py`。','',
'后续优化对象应是“每个批次选中多少无关数据、热点更新会把同一L4重写多少次”，而不是只追求三层计数为0。本轮不自动加入新的在线阈值或改变既定方案。','']
(repo/'docs/three_layer_whole_file_results_20261028.md').write_text('\n'.join(lines),encoding='utf-8')
print(json.dumps(dict(metrics=metrics,compiled_files=len(compiled)),indent=2))
