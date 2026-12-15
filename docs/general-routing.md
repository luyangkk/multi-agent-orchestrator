# mao 通用多 Agent 能力判断与派发方案

> 2026-12-15 定稿。Lu 已确认第 11 节的三项默认值。Batch 1–4 已实现 backlog 1–4（含后验证据汇总与影子推荐对照）。按需探针与 worktree 隔离仍在计划中。
> 来源为 Codex 与 agy 的互盲方案、交叉答辩、Codex 裁决（`2026-12-15-general-routing-codex-adjudication-02`）和 Muse 整合。
> 下文描述目标设计。第 9 节列出已实现的 CLI 操作。编排者负责核实证据、预留资源、审批和派发。

## 1. 总原则

- 能力判断以数据表达。核心不内置厂商排名，具体实例映射放在站点配置中。[共识]
- 先写验收契约，再据此生成可行路径、选择执行者。[codex]
- 所有硬门槛通过后才比较成本。[共识]
- 缺少独立审查者时冻结任务，不得静默自审或降低标准。延期例外见第 6 节。[共识]

## 2. 分层 [agy、codex]

1. **mao Core** 提供 Adapter 接口（probe/dispatch/collect）、纯函数选择器、验收契约运行器、配额池与并发槽、熔断、血缘和决策门。选择器 `plan(契约, 策略版本, 快照)` 返回候选 DAG、资源占用和选择理由。
2. **Strategy Data** 是版本化策略包，包含能力先验、任务维度映射、路径模板、评测集、profile 模板和风险阈值。用户可分享版本差异。
3. **Site Config** 由站点维护，记录节点、账号配额池、权限红线、敏感级和局部覆盖。脱敏后可入 Git。
4. **Live State** 在本地保存预检缓存、池冷却与并发、台账、后验和血缘，不入 Git。

派发前合并为只读快照。核心消费标准化快照，有效权限取声明与实测的交集。

## 3. 三个独立实体与分层统计 [裁决折中]

每个派发目标绑定以下三个实体。[agy]

| 实体 | 记录内容 |
| --- | --- |
| CapabilityProfile | harness、模型、模型族、能力维度 |
| QuotaPool | 账号方案、稀缺度、并发上限、冷却 |
| RuntimeNode | 主机、harness、权限、工具约束（enforced/advisory/denied）、无头支持 |

能力索引限六维，分别为耦合实现、机械执行、对抗审查、裁决综合、可核验研究、长上下文与多模态。对抗审查分看缺陷召回和无错放行。再按渠道与模型版本、角色、难度、effort 档和工具集分层。保留 CLI 版本、任务族和验收版本，只有回放证实等价才合并样本，不固定折算。

- **质量** 以独立核验的首答为准。建造看首稿验收通过率，主审看召回和放行，裁决看盲判一致性，研究看引文支持。没有真值时留空。
- **交付** 看限时完整回执率和耗时 P90。换机可沿用同条件质量证据，登录状态须重新确认。
- **资源** 看共享池余额和冷却。同一计划在同一池只扣一次。[codex]

五类失败中，仅独立核验的 QUALITY 计入能力。INFRA 归节点，QUOTA 和 TRUNCATION 归池，CONTRACT_VIOLATION 单记 compliance_rate。[agy]

## 4. 门槛与冷启动 [裁决折中]

- 每项指标取近 60 天独立核验的首答。n 题成功 s 题时，L 取 Beta(1+s, 1+n−s) 的 10% 分位。普通和高风险的 (n,L) 下限分别试配 (5, 0.55) 和 (10, 0.75)。4/5、9/10、13/14 对应的 L 约为 0.490、0.690、0.764。[codex]
- 先验只排试用顺序，不入 L。先验收缩可能让零样本过线，例如 4.8−1/√2≈4.09 已超过 3.8。
- 新单元首日可做有独立兜底的低风险切片或同难度 shadow 任务，跨波累积样本达标后转正，禁止单独放行。
- 必跑本地零成本 L0 预检，核对 PATH、登录线索、版本、包装器参数与无头权限，结果按 TTL 缓存，禁止读取凭据。廉价池定期复测固定题，防止 auto 静默换模，退化时冻结旧分。
- 稀缺池主动盲测预算默认为零。只有缺陷召回缺少真值、阻断主位且真实任务无法补证时，才可逐单另批一对盲题，含已知缺陷题与无缺陷题各一。保护必需任务和裁决保底，重复题不增加样本。

## 5. 任务打标与选择算法 [裁决整合]

1. 任务书写明任务族、读写范围、所需工具、跨模块依赖、未知根因、验收项（机器断言或独立签核）、敏感级、可逆性、期限和独立规则。缺少范围或授权时退回补齐。耦合、未知根因或缺客观判据按高风险处理。
2. 联合选择路径。枚举直写、补丁加隔离执行器验收等模板。无命令权限的作者可交付补丁，由执行器代应用并保留原作者。只有覆盖同一验收条件的路径才可替换。[codex]
3. 硬过滤未就绪、越权、上下文不足、数据禁出、冷却中、槽满、角色冲突、关键路径 P90 超时或指标未达 (n,L) 门槛的候选。逐项记录淘汰原因。
4. 计算全计划最小余量 m=min(L−门槛)，纳入限时完整回执率。高风险先最大化 m，再省稀缺额度。普通任务先省稀缺调用，再比 m。平局按预计耗时、稳定 ID 排序。effort 随组合选出，高档须有分档证据，不做难度线性插值。
5. 保存输入快照、门槛、首选、备选及淘汰理由。点名不得绕过物理、安全、资源、验收和强制独立签核门。仅统计门槛可经决策门逐单特批，记录批准人、理由和期限。[agy]

## 6. 配额、可用性与独立性

**配额池** 记录窗口、上限、已用、预留、保底、并发和冷却截止时间。目标是按计划 ID 在单事务内幂等预留全部必需节点，保底仅供指定角色使用。开工抢槽时复检，取消时释放未启动份额，失联按上界扣。余额未知时采用每波调用上限。[codex]

**可用性** 按执行端、模型、档位、模式、任务族和时限分组。每派一票，限时完整回执算成功，沿用 (n,L) 门槛。启动率和截断率仅供诊断，避免池级双阈值误判小样本。未达标者仅用剩余额度做非阻塞 shadow 补查，6 分钟无首件或 10 分钟无回执即隔离，主审无需等待。同组补查样本达标后自动复位。[裁决折中]

**独立性** 按提交历史登记全部作者，代应用补丁保留原作者。以主体 ID 跨账号、主机、会话判重。作者集合、主审、裁决者两两不相交，可增加异模型族约束。先填候选最少的角色（MRV），选作者时为唯一主审留位。必需角色无解时冻结。争议先由预注册复现断言定案，否则第三人裁决。隔离自审仅可辅助修改，不能满足独立签核。[裁决整合]

**无主审例外** 仅契约允许延期的低风险全绿单可逐单获批后记债放行。登记补审人与到期日，债未清不得标 verified。中高风险、P0 和共享状态任务冻结。[已确认]

## 7. 失败分类与降级 [裁决折中]

| 类别 | 处理 |
| --- | --- |
| `INFRA` | 启动或权限错时停派并修环境。修因后重派至多 1 次，禁止升 effort 或换强模型掩盖。 |
| `QUOTA` | 429 时冻结共享池。按 Retry-After 或先 15 后 30 分钟退避，两次仍失败则停波。只拆可独立验收的子项，不降门槛或转派给能力不足者。 |
| `TRUNCATION` | 过滤截断、逾期或缺回执记 unverified，隔离迟到件，禁止自动重试。按定界符回收完整条目。 |
| `CONTRACT_VIOLATION` | 可归责的篡改验收或越界单列，判 refuted、禁局部修补，记 compliance_rate。基线已绿或验后他人改树只记 unverified，重验或换断言，避免一律回滚。 |
| `QUALITY` | 独立验收证伪记 refuted 与质量负例，附日志差异。实现限修 1 次，审修最多 2 轮，每轮新证据。同错再现则重选，无合格替代仅拆可独验子项或等待。 |

## 8. Profile 与站点实例 [agy、裁决修正]

- Profile 只调权重、门槛和无解策略。本批提供 scarce-senior 模板，其他候选模板为 flagship-trio / single-agent / cheap-swarm / compliance。[Muse+agy]
- [scarce-senior 模板](../profiles/scarce-senior.json) 记录默认门槛、排序和缺位策略。选择器使用本节所述固定策略，版本参数用于标识回放输入，不加载策略脚本。[站点配置示例](../profiles/site-config.example.json) 可供注册表直接导入。所有模型提示、账号映射和节点限制均由站点提供。

## 9. 落地 backlog [裁决采 agy 顺序]

1. **Batch 1 已实现** · L0 预检、五类失败台账、池锁与冷却。
2. **Batch 2 已实现** · 独立验收契约与三态判定。检查测试篡改、空断言和验后改树，保留证据包作为质量标签的真值来源。
3. **Batch 3 已实现** · 三实体注册表、只读快照、纯函数选择器、回放与并发不变量测试。同步修正 Batch 2 的执行器、归责窗口、台账原子性及漂移证据，见下文。
4. **Batch 4 已实现** · 后验证据汇总与影子推荐对照（按单元×维度×任务族×角色与近 60 天窗口计算 `(n,s)` 与 Beta 下界 `L`，直接导出 Batch 3 选择器输入；记录计划推荐与实际选择对照，无派发副作用）。
5. **计划中** · 按需探针（廉价池漂移复测）+ worktree 写隔离。

能力维度上限为 6，模板上限为 5。范围排除插件市场、在线 RL、黑盒 bandit 和自动抓榜单。编排者保留覆盖权。[agy+Muse]

### Batch 1 操作说明

所有命令均支持 `--json` 与 `--state-dir <目录>`。多个编排端要共享同一份状态才能互斥。常规数据库命令及 `db recover-upgrade` 在同一事务中补齐 v7–v10 表和索引、核对完整性及外键，再更新版本号。健康 v6–v9 的原表和记录保持不变。升级前同步更新所有节点，旧程序会拒绝打开更高版本的库。

#### L0 本地预检

```bash
mao preflight --ttl 300 --json
mao preflight --refresh --json
```

在实际执行节点运行。按名称查找 claude、agy、codex，在临时 HOME 和工作目录中读取 `--version` 与 `--help`。只取版本号及所需参数的支持情况，禁止运行付费题。配置目录只查存在性，`login_probe.present` 是线索，不能证明已登录，故 `login_state` 为 `unknown`。`headless_supported` 表示帮助文本列出所需模式，缺证据时为 null，实际工具权限仍须核对。Codex 仍通过 generic 模板派发。

快照在状态目录的 `preflight.json`，无需打开数据库。`cached_at` 为 UTC 时间，`from_cache` 标明是否命中。TTL 默认 300 秒，0 或 `--refresh` 强制重测。切换 PATH、配置目录或升级 CLI 后请刷新。

#### 失败台账

```bash
mao ledger record --class INFRA --reason "runner lacks execute permission" --json
mao ledger list --class INFRA --limit 20 --json
```

两条命令均可加 `--dispatch <已存在的派发 ID>`，查询默认取最近 50 条。手工原因只写脱敏证据。派发终态和失败回执在原事务内同步记账。启动或权限错误记 INFRA，429、限流或额度耗尽记 QUOTA，超时或缺回执记 TRUNCATION。缺回执时尝试从普通日志文件末尾 4 KiB 识别更具体的配额或权限信号。结算条目只含固定原因码。记录反映结算当时的信号，迟到回执仍按原流程处理。未知原因不猜测。Batch 2 契约证伪自动登记 CONTRACT_VIOLATION 或 QUALITY，其他独立审查结论可手工登记。仅经核验的 QUALITY 可计入能力，原始台账本身不计算统计指标，也不改变熔断或任务签核状态；后验统计与导出见下方 Batch 4 的 `mao evidence` 命令。

#### 共享配额池

```bash
mao pool create --id senior --max-lanes 1 --per-wave-cap 3 --scarcity high --reserve-floor 1 --json
mao pool list --json
mao pool reserve senior --plan-id plan-01 --wave-id wave-01 --units 1 --json
mao pool show senior --json
mao pool release senior --plan-id plan-01 --json
mao pool cooldown senior --seconds 900 --json
```

- 每次修改使用 SQLite 写事务。池内 `plan_id` 唯一。同参数重放返回现有记录及 `replayed=true`，修改单位或波次报冲突。释放后重放保留 `released_at`，不会重新占槽。再次调用请用新计划 ID。
- 每单位占一个并发槽，默认 1。释放返还并发单位。可选的每波上限按同波累计预留单位计算，释放不退波内用量。波 ID 默认 `default`，新波请显式更换。
- 冷却按秒设置，0 清除，过期自动允许新预留。冷却时仍可释放和重放旧计划。拒绝新预留时错误在 stderr 的 `error.details.reason`，分别为 `cooldown`、`lane_limit`、`wave_cap` 或 `reserve_floor`。
- `scarcity` 为 low/medium/high，默认 low。`reserve_floor` 默认 0，非零要求设置每波上限且不超过上限。普通预留满足“波内累计 + 请求量 ≤ 上限 − 保底”。仅独立裁决用量可由协调者加 `--adjudication` 使用到上限。该标记由协调者背书，CLI 不认证角色。保底保护波末的固定份额，提前裁决也计入累计。
- 预留按单池提交，启动前逐池确认。若后续池拒绝，停止派发并释放已占槽，重取用量后重排。退出后确认释放，遇限流设置冷却。worker 不自动绑定池。

### Batch 2 独立验收契约

#### 协调者工作流

派发前准备受信的验收脚本和 UTF-8 JSON 规格文件（普通文件，至多 1 MiB）。下面的 `contract.json` 要求根目录中已有 `acceptance.py`，该脚本在交付物未达标时正常返回非零，达标时返回 0。创建会立刻执行全部基线检查，先审查命令、脚本及其依赖。

```json
{
  "risk": "low",
  "allow_review_debt": false,
  "protected_paths": ["acceptance.py"],
  "checks": [
    {"argv": ["python3", "acceptance.py"], "cwd": ".", "expected_exit": 0, "timeout_sec": 30}
  ]
}
```

```bash
mao contract create --task "$TASK_ID" --root "$REPO" --spec-file contract.json --id acceptance-1 --json
mao contract show acceptance-1 --json
mao contract list --task "$TASK_ID" --json
# 派发并收回交付物，确认执行者已退出后再验收
mao contract verify acceptance-1 --dispatch "$DISPATCH_ID" --json
# 合并前在同一台机器、同一根目录复查
mao contract recheck acceptance-1 --json
```

- `--task` 和 `--dispatch` 创建时至少指定一个，两者必须指向同一任务。已有派发可直接用 `--dispatch` 锁定，不可改绑。先建任务契约再启动 worker 时，`verify --dispatch` 可关联同任务的一次派发，写入本次证据。省略则没有派发归因。`list` 按创建时的绑定过滤。
- `--id` 可省略。变更任意字段时用新 ID 执行 `create --supersedes acceptance-1`，重新声明根目录、绑定和完整规格，重跑基线。旧行保留，`superseded_by` 指向新版，旧版不再接受 `verify`。`show` 展示封存契约与最新 `evidence`，不触发执行或漂移检查。
- `risk` 取 `low/medium/high`，默认 high。`allow_review_debt` 默认 false，只有低风险才可设 true。该标志仅表明允许申请。仍须全绿、逐单批准、登记补审人和到期日。机器判定与 `task verify`、`receipt verify` 的人工签核分开，欠审、缺回执或缺独立签核时不得把任务标为 verified。
- `checks` 至少一项。`argv` 为非空字符串数组，首项是可执行程序。禁止命令字符串。`expected_exit` 为 0–255 的整数，默认 0。`timeout_sec` 可用小数，范围 (0, 86400]，默认 30。`cwd` 默认 `.`。`protected_paths` 默认空数组，应列出所有验收脚本、测试和关键输入。
- `--root` 由协调者指定为本机仓库或任务目录，创建时解析为绝对路径。`cwd` 和保护文件均相对该根目录，拒绝绝对路径、`..`、符号链接路径分量和状态目录。目录及保护文件须已存在。只接受普通保护文件，并在创建时记录内容 SHA-256。

#### 如何读取判定

`verify` 与 `recheck` 成功生成判定时退出码均为 0。自动化必须读取 JSON 的 `verdict` 和 `reasons`。命令错误返回非零，详见 stderr 上的 JSON。每次 `verify` 都执行新一轮，查询既有结论请用 `show`。

| 情况 | 判定和处理 |
| --- | --- |
| 基线已满足预期退出码 | 对应检查标记 `vacuous`，不贡献通过证据，不记违约。全部为空断言时始终 `unverified`，应换能证伪的断言并建立新版。 |
| 至少一项从基线不通过变为通过，全部检查正常通过，保护文件和树稳定 | `verified`。继续核对独立审查、回执和其他门槛。 |
| 保护文件变化且可归责 | `refuted`，记 `CONTRACT_VIOLATION`，停止局部修补。 |
| 保护文件变化但不能归责，或验收期间树改变、快照不可读 | `unverified`，不记质量或违约。保护文件失效时跳过后续检查。 |
| 可信树上有基线正常失败的检查再次返回非预期退出码 | `refuted`，记 `QUALITY`。明确证伪优先于其他检查的未知结果。 |
| 没有明确证伪，但基线或验收超时、启动出错、进程被信号终止，或基线已绿项回归 | `unverified`，按原因修复环境、换断言或重验。 |

归因采用独占派发窗口假设。仅对执行检查前已经发现的内容变化，比较本机文件 mtime 与派发的 `started_at`（缺失则取 `created_at`）至 `ended_at`（未结束则截至检查时）。新建派发的创建与启动时刻使用微秒，旧秒级开始时间的首秒不归责。删除（包括整个祖先目录）取根内最近可达父目录的 mtime。逐段检查时遇到链接或其他替换物取它自身的时间，不穿越链接。根目录失效时不向根外找时间。没有派发、时间不可得或超出窗口则不归责。验收期间首次出现的变化也不归责。时间戳可改写，删除时间仅为估计，并发编辑、跨机时钟差和低精度时间都会影响判断。混合作者或无法确认独占窗口时使用任务级契约且不传派发，另行核对归属。每次证伪与证据在同一事务中通过 Batch 1 协调者接口写一条台账，沿用 `source=manual`，原因只含契约 ID 和证据哈希。

#### 证据、树漂移与安全边界

- v8 在状态库中追加 `contracts`、`contract_evidence`。契约 SHA-256 覆盖绑定、版本前驱、规范化规格、保护文件与基线。对 `show` 结果去掉 `contract_hash`、`superseded_by`、`evidence` 即可复算。证据包含契约哈希、前次证据哈希、派发窗口、各项结果、退出码、耗时、输出及哈希、空断言标志、保护文件对比、树哈希、判定和原因。对证据去掉 `evidence_hash` 后复算。两者均用 Python `json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=True)` 的 UTF-8 字节。读取时校验封存契约、最新证据和对应清单哈希，异常拒绝使用。`previous_evidence_hash` 供审计追溯，常规读取不逐项重算历史链，以免在写事务内反复读取全部旧清单。没有导入判定或直接设置契约结论的命令。
- 快照覆盖根下文件，包括未跟踪文件。清单按相对路径记录模式和内容 SHA-256，链接只摘要链接文本，特殊文件只记模式和类型，不读设备或管道。不计空目录和 mtime，排除各层的 `.mao`、`.git`、`.hg`、`.svn` 以及当前状态目录。保持根目录无凭据和无并发写入，缓存、日志和临时输出放在树外。`verify` 比较检查前后两份快照。`recheck` 只重算快照，变化时追加带时间、旧哈希和变动路径的 `unverified` 证据，快照不可读同样无法放行。不回滚文件、不增加台账。若上轮被证伪，连续漂移的 reasons 保留 `previous_refuted` 和原原因（含 `protected_path_violation`），原违约仍有效。漂移记录的 `checks_run=false`、`checks=[]`，`verification_evidence_hash` 和 `verified_at` 指向上次实际验收。树未变时原样返回最新记录。恢复原内容也需重新 `verify`。
- 基线和验收共用 POSIX 执行器。逐项重新核对 cwd，直接执行 argv，不拼接 shell，关闭 stdin。仅继承 PATH、LANG，HOME 与 TMPDIR 指向本项私有临时目录，设置 `PYTHONDONTWRITEBYTECODE=1` 减少导入产生的树漂移。密钥、令牌、会话等环境变量不传给子进程。每项独立进程组，超时、异常及正常退出均尝试 SIGKILL 清理整组。可用 `waitid(WNOWAIT)` 时先清组再回收组长，其他平台回收后立即尝试清组。禁止启动脱离该组的守护进程。合并 stdout 和 stderr，持续排空，只保存前 64 KiB，新记录的 `output_hash_scope=drained_stream` 表示 `output_sha256` 流式覆盖全部已读原始字节（超时仅至中止处），无此标记的旧记录仅覆盖保存段，展示时用 UTF-8 替换无效字符。`truncated` 表示超出上限。不要在参数或输出中包含秘密。
- 执行名忽略大小写及 `.exe` 后缀，拒绝常用 shell（含 ash、pwsh、cmd）。改名、解释器、`env` 或 `busybox` 包装仍可运行任意命令。只有 Linux 且 `/proc/self/fd` 可用时才用目录描述符固定 cwd。macOS 等回退到路径，验证与子进程 chdir 之间仍有替换竞态。检查期间必须确保目录独占受控。
- 仅协调者执行 `create/verify/recheck`。检测到 worker 标记 `MAO_DISPATCH_ID`、`MAO_TASK_ID` 或 `MAO_LAUNCH_TOKEN` 时拒绝写入。该检查防误用，同一系统用户可清除环境、改库、重算哈希。哈希没有签名，不能证明身份。argv 和 cwd 约束也无法限制任意程序的文件、网络或子进程权限。使用受信的 mao 安装、PATH 和检查代码。面对不可信作者，应在独立系统账号或外部沙箱中执行，并隔离协调者的数据库和写权限。

### Batch 3 注册表与离线选择

#### 准备站点

```bash
mao registry validate --file profiles/site-config.example.json --json
mao registry import --file profiles/site-config.example.json --json
mao registry export --json > site.json
mao registry list profile --json
mao registry show node "$NODE_ID" --json
mao registry create pool --file pool.json --json
mao registry update pool --file changed-pool.json --json
mao registry delete pool "$UNUSED_POOL_ID" --json
```

- `profile/node/pool/unit` 均支持上述五种实体操作。`create/update` 接受带 `id` 的单个完整对象，更新按 ID 全量替换声明。池文件示例为 `{"id":"shared","max_lanes":2,"per_wave_cap":6,"scarcity":"medium","reserve_floor":1}`。站点文件用 `quota_pools` 的键替代池的 id。修改池不会清除预留、累计用量和冷却，不能将槽数改到低于在用量。被引用的实体、有预留历史的池均不能删除。
- 以[站点示例](../profiles/site-config.example.json)为准。顶层可选 `profile` 是站点策略标签。`capability_profiles`、`runtime_nodes` 和 `agents` 是数组。`agents` 中的单元绑定 profile_id、pool_id、node_id、principal_id，用量和冷却由池维护，工具权限由节点维护。节点与能力档案须使用同一 harness。跨账号同一主体复用 principal_id，禁止按会话生成。单元可限制 task_families、risks、require_all（任务 flags 必须全部具备）、author_paths，可声明 effort_tiers 和 require_delivery。
- 档案的 dims 取六维子集，名称为 `coupled_implementation`、`mechanical_execution`、`adversarial_review`、`adjudication`、`verifiable_research`、`long_context_multimodal`。priors 对每个声明维度恰好一项，score 取 0–5，confidence 取 0–1，source 是来源 ID，timestamp 为带时区的 ISO 时间。ID、主机别名、版本标签等用字母数字开头，可含点、横线、下划线，禁止连续点。
- 只导入受信的无凭据配置。未知字段、疑似密钥字段、重复键、越界值、悬空引用会被拒绝。错误以非零退出码和 stderr 的 `error` 对象报告。字段筛查无法识别伪装在普通值中的秘密。路由输入均为 UTF-8 JSON 普通文件，每份不超过 1 MiB。
- `validate` 离线校验完整站点。`import` 在一个事务合并，不删除缺席条目。相同声明重放成功，冲突回滚，改动请用 update；站点策略标签首次设置后保持固定。`export` 仅含声明，按 ID 排列并补齐池默认值。v9 只追加档案、节点、池策略、单元绑定和站点标签表，旧 v8 池无策略时使用 low 和 0。

#### 生成可回放的输入

```bash
# 在每台执行主机运行，分别保留结果
mao preflight --refresh --json > local-l0.json
# 回到共享状态的协调端，按主机别名传入，可重复 --preflight
mao registry snapshot --wave-id wave-01 --preflight local=local-l0.json \
  --inputs inputs.json --json > snapshot.json
mao plan --requirement requirement.json --strategy-version routing-v1 \
  --snapshot snapshot.json --json > plan.json
```

快照的 `site`、`usage`（active_units、wave_used、cooldown_until）取自一次一致性读取。`as_of` 固定冷却比较时刻，`wave_id` 指定波次。按 host 和 harness 投影 L0 为节点 reports。二进制存在、取得版本、明确支持 headless 且节点允许才 ready。预检无法证明登录与权限，协调者核实报告来源、版本、时效及实际运行模式，独立填写 measurements。未提供报告的节点不就绪。

节点 permission 按 none < read < write，工具 files/shell/network/isolation 按 denied < advisory < enforced，逐项取声明与测量较小者。未测为 none 或 denied，不就绪时也关闭权限。快照列出 effective_nodes，选择器重新计算并拒绝不一致的结果。敏感级上限由受信站点声明，顺序为 public < internal < restricted。

以下 `inputs.json` 用虚构节点和单元 ID 说明格式，实际需换成本站 ID 和独立取得的数据。两部分都可以省略，缺少证据会冻结。

```json
{
  "measurements": {
    "build-node": {"permission":"write","tools":{"files":"enforced"}},
    "check-node": {"permission":"read","tools":{"files":"enforced"}}
  },
  "evidence": {
    "writer": {"default":{"p90_seconds":300,"stats":{
      "mechanical_execution":{"n":12,"s":12},
      "delivery":{"n":12,"s":11}
    }}},
    "checker": {"default":{"p90_seconds":180,"stats":{
      "defect_recall":{"n":10,"s":9},
      "clean_pass":{"n":10,"s":10},
      "delivery":{"n":12,"s":12}
    }}}
  }
}
```

- 调用方可使用 Batch 4 的 `mao evidence export --task-family <族>` 直接生成本格式（也可经 `mao registry snapshot --evidence <文件>` 传入），或按第 3–4 节手工提供同任务族、版本、难度和验收条件的近 60 天独立核验去重汇总。选择器本身不读台账。无标记的 `{n,s}` 断言为已筛选汇总，0 ≤ s ≤ n ≤ 1,000,000。质量失败计入 n 而不计入 s。交付率单独按限时完整回执统计。若某桶带非空 failure_class（含 TRUNCATION）、verified=false 或 verdict 为 unverified/refuted，整桶按零有效样本处理，不能用它表示干净汇总。无法从裸计数辨别内部混入的无效样本。
- evidence 按单元、effort、stats 索引，未分档用 default，声明多档时各自提供记录。每个必需维度独立过门，审查维度必须同时有 defect_recall、clean_pass。若另有审查总分或同名角色指标也需过门。任务或单元要求交付率、或单元任一档提供 delivery 时，选中档必须独立通过交付门。缺证据按零样本，不跨档借用。
- 低风险沿用普通统计门。按第 4 节计算 Beta 的 10% 分位，普通需 n≥5 且 L≥0.55，高风险需 n≥10 且 L≥0.75。角色 dims 中的数值为附加 L 下限，取与风险门槛的较大者。先验分不参与正式候选过滤、排序或 Beta 计算。

`requirement.json` 示例给出两条允许的路径。只列能满足同一验收契约的路径，事先核准范围、工具、旗标和敏感级。

```json
{
  "task_family":"mechanical", "risk":"normal", "sensitivity":"internal",
  "deadline_seconds":600, "flags":["bounded_scope"], "require_delivery":true,
  "paths":["direct-write","patch+isolated-executor"],
  "roles":{
    "author":{"dims":{"mechanical_execution":0.55}},
    "lead_reviewer":{"dims":{"adversarial_review":0.6},"permission":"read","tools":{"files":"enforced"}}
  },
  "independence":{"authors":[],"author_families":[],"different_family":false},
  "named":{}
}
```

#### 阅读计划并预留

1. 必需 author 和 lead_reviewer，列出 adjudicator 时也必须满足。所有角色至少 read，files 默认 enforced，可显式要求 advisory。直写作者须 write。补丁作者可只读，保留其主体和历史作者；额外的 executor 默认需 mechanical_execution，必须 write，files、shell、isolation 必须 enforced。roles.executor 可指定维度和附加要求，仅适用于补丁路径。这里的隔离能力须由外部提供和核实，mao 不创建 worktree。
2. 主体两两不同，历史作者不得担任其他角色。different_family=true 还要求模型族分离，有历史作者时须填 author_families。按剩余候选数从少到多选角，每步前瞻并回溯，避免占用唯一主审。每单位提供的 p90_seconds 按串行路径相加，与可选 deadline_seconds 比较；缺测只检查已知小计，总时长为 null，协调者另行核实。
3. `status=planned` 时 PICK 给出路径、各角色的单元与档位、主体、门槛计算、作者集合和 reservations。高风险先最大化最小余量，再最小化高稀缺池单位数；low/normal 反序。再比总耗时（未知排后）、稳定路径名、按角色排序的单元和档位 ID。feasible_count 含首选，NEXT 最多列前三个备选。SKIP 按路径、角色、单元和档位记录原因，带 when_assigned 的条目只在所示部分组合下冲突，每类保留一个见证。
4. `status=frozen` 时 PICK 为空，即使命令退出码为 0 也必须停派。检查 reasons 和 SKIP，补齐合格人选或可信测量后重排。选择器不批准记债。点名如 `"named":{"author":"writer"}` 限定候选；仅当完整组合除被点名者统计门外可行，overrides 才列 override_requires_approval，approver、reason、expiry 留空待外部逐单审批。无授权输入开关，不能据此派发或自审。
5. shadow 最多推荐一个未过主审指标、仍满足权限与独立性且有余量的补查者，优先避开高稀缺池，再比较先验最低分和稳定 ID。不可签核、不可阻塞主线，360 秒无首件或 600 秒无回执隔离。它不占用 PICK 的预留，实际补查须另行预留并执行隔离策略。
6. 按 reservations 中的 wave_id、pool_id、units 调用 `mao pool reserve`，全计划复用同一 plan_id，每池一次，同池多角色串行共用一个单位。仅 adjudication=true 可加 `--adjudication`。确认全部预留成功、角色独立及环境仍有效后才由协调者启动。计划本身不预留、不派发。
7. 保存两份输入、策略版本、代码版本和输出。`mao.selector.plan(requirement, strategy_version, snapshot)` 无 I/O、时钟、随机数或输入修改。snapshot_sha256 和 requirement_sha256 按与契约相同的规范 JSON 计算。相同输入即使对象键重排也可重放，数组顺序属于输入。重新生成快照会改变时间或用量。哈希只用于校对，不能证明数据真实或仍有效。

### Batch 4 后验证据汇总与影子对照

#### 归因与后验统计

```bash
# 为已存在的派发记录路由归因（契约结论、失败台账与回执自动汇总）
mao evidence record --dispatch "$DISPATCH_ID" --unit writer \
  --task-family mechanical --role author --dimension mechanical_execution \
  --deadline-seconds 300 --json

# 审查/裁决/研究等无契约场景：每个维度均须先 record 归因（可在 record 时一并传入结论，或事后用 verdict 补录）
mao evidence record --dispatch "$REVIEW_DISPATCH_ID" --unit checker \
  --task-family mechanical --role lead_reviewer --dimension defect_recall \
  --verdict verified --verdict-source independent_review --json
mao evidence record --dispatch "$REVIEW_DISPATCH_ID" --unit checker \
  --task-family mechanical --role lead_reviewer --dimension clean_pass --json
mao evidence verdict --dispatch "$REVIEW_DISPATCH_ID" \
  --dimension clean_pass --verdict verified --verdict-source independent_review --json

# 查询近 60 天分层统计（支持 --as-of 固定回放时刻）
mao evidence stats --task-family mechanical --window-days 60 --json
mao evidence list --unit writer --limit 20 --json
```

- **质量样本规则**：仅统计近 60 天窗口 `[as_of − window_days, as_of]` 内的首次尝试（`attempt = 1` 且 `retry_of IS NULL`），且须经独立核验（`verified` 记成功，`refuted` 记失败）。`TRUNCATION`、`QUOTA`、`INFRA` 绝不扣减质量；`CONTRACT_VIOLATION` 单列至 `compliance`（`compliance_rate`、`violations`、`L`）；`unverified`、`internal-only` 回执与重试均计入 `excluded` 而不入 `(n,s)`。只有窗口内的运维、`CONTRACT_VIOLATION` 和手工 `QUALITY` 台账行行使上述优先级；窗口外旧行不再遮蔽当前窗口内的独立 verdict、核验回执或契约样本，窗口内手工 `QUALITY` 仍对已验证契约失败关闭。契约证据在读取时校验 SHA-256，验后漂移降级为 `unverified`，已证伪后漂移保留 `previous_refuted`。
- **跨维度归因一致性**：同一 `dispatch_id` 可记录多个 `dimension`，但 `unit_id`、`effort`、`task_family`、`role`、`mode`、`deadline_seconds` 必须一致；冲突返回结构化 `conflict`（含 `conflicting_fields` 与 `existing_dimension`）。相同维度的幂等重放不变，不同维度可分别记录 verdict 和 notes。
- **统计下界复用**：所有 `L` 值直接调用 `mao.selector.beta_lower(n, s)` 与 `BASE_GATES`，不另写近似公式（`4/5 → 0.490`、`9/10 → 0.690`、`13/14 → 0.764`）。
- **交付与耗时 P90**：每派一票（按 `dispatch_id` 去重，含重试），按 `unit × effort × harness × model × mode × task_family × deadline_seconds` 分组。无截断、限时内完成且 `outcome=succeeded` 的回执记交付成功；`p90_seconds` 取已完成回执耗时的最近秩 P90（`sorted[ceil(0.9*k)-1]`），另报 `startup_rate` 与 `truncation_rate` 诊断。
- **资源与节点信号隔离**：`resource` 汇总池级实时状态与窗口内 `QUOTA`/`TRUNCATION` 计数，`node_health` 汇总节点级 `INFRA` 计数，均与质量完全分离。

#### 直接导出给 Batch 3 选择器

```bash
# 方式一：合并外部 measurements，直接作为 registry snapshot 的 --inputs
mao evidence export --task-family mechanical --measurements measurements.json \
  --json > inputs.json
mao registry snapshot --wave-id wave-01 --preflight local=local-l0.json \
  --inputs inputs.json --json > snapshot.json

# 方式二：单独导出 evidence，由 registry snapshot --evidence 直接消费
mao evidence export --task-family mechanical --json > evidence.json
mao registry snapshot --wave-id wave-01 --preflight local=local-l0.json \
  --inputs measurements.json --evidence evidence.json --json > snapshot.json

mao plan --requirement requirement.json --strategy-version routing-v1 \
  --snapshot snapshot.json --json > plan.json
```

- `export` 必填 `--task-family`，仅输出注册表中存在的单元及已声明 `effort_tiers`，并在返回前通过 `mao.selector.validate_evidence` 校验。同一 `(unit, effort, dimension)` 下若混有多个角色、验收版本、难度或 CLI 版本，或同一 `(unit, effort)` 的交付样本混有多个 `deadline_seconds`、`mode`、`harness` 或 `model` 可用性分组，命令均拒绝静默合并（返回冲突错误），需显式筛选（如 `--deadline-seconds`、`--mode` 等）。

#### 影子推荐对照

```bash
# 记录计划推荐与实际选择（仅记录，不修改计划、不预留池、不派发）
mao shadow record --plan-file plan.json \
  --actual-path direct-write \
  --actual-role author=writer:default --actual-role lead_reviewer=checker:default \
  --task "$TASK_ID" --dispatch "$DISPATCH_ID" --task-family mechanical \
  --override-reason "coordinator matched plan" --json

# 事后补充结果并生成命中率与分歧报告
mao shadow outcome "$COMPARISON_ID" --outcome verified --notes "all checks passed" --json
mao shadow list --disagreements-only --json
mao shadow report --task-family mechanical --json
```

- 支持 `--actual-file <json>`、内联 `--actual-path`/`--actual-role` 或 `--actual-frozen`；`report` 统计总次数、`exact_match` 命中率、`unit_match` 命中率、按 `planned/frozen` 和 `agreed/disagreed` 的结果分布、按角色一致率及完整分歧列表。
- **安全与升级**：v10 仅追加 `dispatch_evidence`、`shadow_comparisons` 两表及 4 个索引，兼容保留全部 v9 数据并经完整性与外键核查。`evidence record/verdict` 与 `shadow record/outcome` 仅允许协调者调用（检测到 worker 环境变量时拒绝写入）。证据 notes、shadow `override_reason` 和 outcome notes 在持久化前拒绝明显的凭据赋值、Bearer token 与私钥标记；正常讨论 token 使用或 authorization 流程的非敏感文字不受影响。

## 10. 分歧裁决表

| 设计问题 | 裁决 | 理由 |
|---|---|---|
| 建模键 | 三实体与分层统计 [折中] | 五元组会遗漏共享池，八元组分桶样本过稀。回放证实等价后可合并样本。 |
| 统计门槛 | 中性 Beta 门槛，先验仅用于排序 [折中] | 先验收缩可能误放零样本。冷启动可用有独立兜底的切片。 |
| 探针预算 | 稀缺池免常规探针，廉价池复测，盲测特批 [折中] | 在保护稀缺配额的同时验证模型漂移与缺陷召回。 |
| 路径排序 | 采用最小余量 m [codex] | 加总效用可能掩盖弱项，最小余量无需调权。 |
| 可用性 | 分组回执率门槛与 shadow 补查 [折中] | 池级双阈值对小样本容易误判。 |
| 点名 | 只允许特批统计门槛 [agy] | 给紧急处理保留空间，保住安全和签核要求。 |
| 失败分类 | 分五类并确认归责 [折中] | 单列篡改，防止把验后改树误判为违约。 |
| 角色配置 | 按证据动态调整 [agy] | 团队池交付恢复后可自动承担主审。 |
| 实现顺序 | 预检、台账、池锁先行，验收先于选择器 [agy] | 先限制环境与配额故障，再建立可信质量标签。 |
| 唯一主审 | MRV、前瞻与无解冻结 [整合] | 避免选作者时占用最后一个独立主审。 |

## 11. 已确认的默认值（Lu，2026-12-15）

1. 无主审时，只有契约允许延期、低风险且全部检查通过的任务，才可逐单获批后记债放行。登记补审人和到期日，债未清不得标 verified。中高风险、P0 和共享状态任务冻结。
2. 稀缺池盲测预算默认为零。仅在第 4 节的条件成立时逐单另批一对盲题，保护必需任务和裁决保底额度。
3. 局部修复上限为实现 1 次、审修最多 2 轮。每轮都要提供新证据，同错复现则重选。
