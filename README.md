# DockerManager-Agent

Go 编写的节点执行器，主动连接 DockerManager 注册、发送心跳、拉取期望状态并操作本机 Docker。无需开放节点入站管理 API；玩家端口仍须在主机防火墙开放。

![Agent 执行关系](docs/images/architecture.svg)

Agent 仅通过 Unix socket 控制本机 Docker Engine。容器启用资源限制、no-new-privileges 和能力裁剪；每个工作负载使用独立 named volume。删除容器保留数据卷，离线时已有游戏容器继续运行。

新建、重建和迁移目标容器的每进程 `nofile` 软、硬限制均为 65536。该值会覆盖 Docker 的默认值，升级前请核对节点原有限制和游戏的文件描述符需求。日志沿用 `json-file`，每份 10m，最多 3 份。非阻塞模式下 1m 缓冲写满会丢弃新日志，避免慢盘阻塞游戏进程。升级不会为应用这些设置重建已有容器。

文件管理支持目录列表、文本读写、分块上传下载、建目录、重命名、删除文件或空目录。单文件限 100 MiB、目录列表限 1000 项，编辑限 1 MiB；路径限制在实例默认 local 卷内，拒绝链接、硬链接、特殊文件和跨挂载。上传校验 SHA-256 后原子替换，同目录最多 4 个未完成上传，新上传会回收超过两分钟的暂存。游戏控制台轮询最近日志并向游戏进程 stdin 写入命令，不创建 Shell。

跨节点迁移要求两端 `migrationSupported=true`。源节点停止游戏并归档，归档成功后移除容器、保留卷。目标节点校验归档，原子恢复数据后等待主控切换。归档限 10 GiB（含 tar 头和填充）、10 万项，仅支持普通文件和目录。源节点、主控和目标节点都需要足够的临时空间。

只有本次迁移创建的空卷允许写入。重试或迁回旧节点时，Agent 会确认卷属于当前实例，并对已有数据按同一格式重新计算归档大小和 SHA-256。两者都一致才可复用，核验无需额外写入一份归档。文件权限、归属或修改时间不同也可能导致摘要不同。即使旧卷为空也不会覆盖。

部分 Docker 版本会在原子恢复目录时更新卷的 `CreatedAt`。Agent 在解包前和交换前确认目标仍是同一空目录，交换后立即同步父目录，重新读取卷信息。拉取镜像后、创建容器前，再核对卷归属、挂载点、`CreatedAt` 和迁移标签。Agent 持有实际恢复或校验过的目录句柄，确认迁移前再次核对目录身份。检测到卷丢失或替换时中止迁移。

迁移挂载和有硬配额的新卷使用 `NoCopy`，防止 Docker 把镜像默认文件写入空存档。模板应能自行初始化空数据目录。其余新购实例沿用镜像初始化行为。迁移期间不要从其他进程修改或替换卷。若同步或清理失败，先按日志核对并备份保留的 `.dm-import-*` 目录和两端存档，再处理原迁移。

迁移失败时保留源卷，不自动回源。先排查空间、网络或镜像问题，再重试原迁移。若两端数据有差异或卷归属不符，需要管理员先备份并核对，重复重试不会合并数据。确认后自动清理中转归档，源卷由管理员按保留策略回收。

## 停机备份与恢复

Linux amd64/arm64 节点向主控声明 `backupSupported`。套餐启用备份后，先在面板正常停服并等节点确认，再创建备份或恢复。归档限制与迁移相同。主控和 Agent 暂存目录都要预留完整归档空间，恢复还要在卷所在文件系统容纳一份解包后的存档。

每次恢复先上传当前卷的回退副本，随后下载并校验目标副本。在同一文件系统解包并复核目标和原目录摘要后，用 `renameat2(RENAME_EXCHANGE)` 交换目录，保留原目录为卷内与 `_data` 同级的 `.dm-rollback-<任务ID>`。内容完全相同时只校验。恢复完成后仍为停机状态，核对存档再开服。面板可选择回退副本再次恢复。

切换结果不明时会保留任务锁，Agent 重领后核验双方内容。请先保存两份目录，核对任务、挂载点和日志，禁止手工覆盖或删除未确认的目录。删除主控副本不会移除节点保留目录。保留卷和旧目录需由管理员核对归属、另行备份后按保留策略回收。

## 数据卷硬配额

默认 `DM_DISK_MIB=0`，不接受有硬配额的新实例。启用前先检查以下条件。

- Linux amd64/arm64 支持 `quotactl_fd`（上游内核 5.14 起）。Docker 默认 local 卷的实际文件系统必须为可写 ext4，启用 project、quota 功能并以 `prjquota` 挂载。用 `findmnt -T /var/lib/docker/volumes` 检查，非默认 data-root 改用实际路径。
- 每个文件系统为 Agent 独占项目号 `0x40000000` 到 `0x7fffffff`。Agent 需要 `CAP_SYS_ADMIN`，且能力边界集必须移除 `CAP_SYS_RESOURCE`，防止上传或解包越过硬限制。发布包中的 systemd unit 已排除后者。自定义卷路径还须对服务可见且可写。
- 在 `/etc/dockermanager-agent/config.env` 设置可售 MiB 总数，扣除系统、镜像、日志、无配额卷、保留卷、临时文件和恢复空间。重启 Agent，核对主控 `GET /api/v1/nodes` 的 `diskMiB` 和 `usedDiskMiB`。在隔离卷实际写满并观察到 `Disk quota exceeded` 后再开放套餐。

配额只覆盖实例数据卷，按磁盘块计量，容器根文件系统、日志及主控归档另计。存量普通卷不会自动转换。已有配额的节点不可直接关闭配额、降低到低于实例所需的额度或降级到旧版本。运行时无法通过本机配额检查会尝试正常停服并上报错误，Docker 查询失败时仅报错并重试。

## 编译

需要 Go 1.24+、Python 3.9+。

```bash
go test -timeout 60s ./...
go vet ./...
python3 tests/deployment_test.py
bash scripts/package.sh v0.1.0 amd64
bash scripts/package.sh v0.1.0 arm64
```

每个架构产物为 `dist/dockermanager-agent_<版本>_linux_<架构>.tar.gz`，包含二进制、部署脚本、systemd unit、配置示例、README、版本号与文件校验清单。所有文件位于包根目录，无需分别下载。Actions 编译两个架构并上传 artifact，`v*` 标签发布 Release。

## 部署

目标为 Linux、systemd、Python 3.9+ 和 Docker Engine。Agent 启动时协商 API v1.41–v1.45；宿主必须支持 memory、swap、CPU quota 和 PID 限制。能力缺失的节点不接受新调度，但仍可停止或删除已有容器。先在 DockerManager 新建节点，配置公开连接地址、端口范围及扣除系统开销后的容量，保存一次展示的节点凭证。

玩家端口发布到 `0.0.0.0`，会监听所有 IPv4 网卡。请为节点端口池预留独占范围，在上游防火墙或 Docker 的 `DOCKER-USER` 链限制来源。主控将同端口和固定容器端口模板都解析成数字，Agent 按 `hostPort:containerPort/protocol` 发布。确认运行时核对实际发布的数量、绑定地址、端口和协议，忽略只声明 EXPOSE 的未发布项。游戏进程还须在容器内正确监听，Docker 的运行回执不保证游戏已经可以连接。

从可信来源取得包内的 `deploy.py`，传入独立的下载前缀和主控根地址：

```bash
sudo python3 deploy.py \
  --download-base-url downloads.example.com/agent \
  --version v0.1.0 \
  --manager-url https://manager.example.com
```

脚本隐藏输入节点凭证，也可使用 `--node-token-file /root/node-token` 从受保护文件读取；不支持把密钥直接放在命令行参数里。首次生成 `/etc/dockermanager-agent/config.env`，权限 0600。

下载 URL 为 `https://downloads.example.com/agent/dockermanager-agent_v0.1.0_linux_amd64.tar.gz`。下载前缀可以包含任意目录；`--manager-url` 只接受根 origin，Agent 固定调用 `/api/v1/agent/*`。未带协议默认 HTTPS，仅 loopback 允许 HTTP。用 `--print-url` 检查下载路径，用 `--archive <包>` 本地安装，或用 `--sha256 <可信摘要>` 校验下载包。

默认 `DM_DOCKER_SOCKET=/var/run/docker.sock`。服务以 root 运行，因为控制 Docker 等同主机管理权限。节点凭证只能操作分配给自己的工作负载。一个 Docker Engine 只能绑定一个节点身份；进程锁和服务管理防止同机双 Agent。

systemd unit 允许写 `/var/lib/docker/volumes`。使用自定义 Docker data-root 时，应通过 unit override 为实际卷父目录加入 `ReadWritePaths`，否则文件和迁移操作会明确失败。升级时确认该路径权限；不要为容器开放 Docker socket。

部署后执行 `systemctl status dockermanager-agent` 并在主控面板确认节点已注册、心跳新鲜且 Docker 就绪；systemd active 不等于远端注册成功。日志可用 `journalctl -u dockermanager-agent` 查看。

## 升级与数据

升级前先核对只有 tag 的历史实例，处理完这类实例正在进行或等待重试的迁移。新版主控在停源前拒绝发起此类迁移。新版 Agent 在创建容器前要求镜像带固定的 SHA-256 摘要，迁移两端还须使用相同的镜像引用。已有容器仍可启停和删除，容器丢失后不能再凭 tag 重建。删除保留卷，请先备份数据并核对原镜像。

先升级主控，再升级 Agent，确认节点 `ready=true`、`resourceReports=true` 及套餐要求的存储能力后启用 SFE 新购。Agent 按完整实例 ID 串行执行电源、文件、游戏命令、备份、恢复和迁移中的本地卷操作。等待锁的命令到期即退出。不同实例的慢镜像拉取不会占用停止或删除任务的锁。

Agent 每 5 秒读取意图。启动或拉取、停止或删除这两组任务各允许 4 个并发，每组从上次派发的最后一个实例之后继续轮转。执行成功的实例在 1 分钟后可以再次复核，执行失败的实例在 15 秒后可以重试。任务积压时，实际等待时间还取决于可用的执行名额。

主控在注册或心跳响应中声明 `metricsSupported=true` 后，Agent 对已确认运行的容器独立读取 Docker 单次统计。每轮最多并发 8 个，单容器限 2 秒，整轮限 8 秒。前 6 秒派发，余下时间供已接收的任务完成。下一轮从上次实际派发的最后一个实例之后继续，未轮到的实例保留同一修订的基准。采样不占用电源操作的执行槽。

每 10 秒一次的心跳只发送各实例最近 10 秒内的最新有效读数，同一读数最多上报一次。旧主控未声明能力时不采样，回滚后若含统计的心跳返回 400，Agent 去掉统计重试一次并重新协商。

CPU 根据相邻计数差与时间差计算，单核为 100%。内存按 Docker 工作集口径扣除可回收文件缓存，网络按各接口累计收发字节求和。首次采样、修订变化、容器重启或重建、计数回退、读取失败后都需要重新建立基准。实例过多或 Docker 响应慢时，若同一实例相邻读数间隔超过 30 秒，也会重建基准，面板可能持续暂无统计。主控仅在内存中保留有效期为 30 秒的读数。采样不替代升配所需的实际资源限制回执。

`/var/lib/dockermanager-agent/pending` 保存已发出但结果未确认的 Docker 变更，systemd 的 `StateDirectory` 保留该目录。断连或 Agent 重启后先核对实际结果，无法确认时保留容量与订单，禁止凭 404 提前退款。资源更新响应丢失时，即使 `HostConfig` 已显示新额度，也不能证明运行时更新完成，必须人工核对。若日志持续出现 `unconfirmed Docker`，管理员应先禁用该节点调度、停止 Agent 并重启 Docker，确保旧 Docker 请求不再执行；核对标记对应的容器归属、实际状态及 cgroup 额度后才可移除对应标记，再启动 Agent。不要清空整个目录；Docker 重启会影响该主机上的容器，应安排维护窗口。

游戏重启先给当前进程 30 秒退出，Agent 确认停止并记录修订后启动容器。如果 Agent 在两步之间中断，恢复时继续启动。旧版遗留的 `unconfirmed Docker restart` 只有动作名，运行状态无法证明那次重启是否生效，需要按上面的步骤人工核对。

Agent 只在进程运行满 2 秒后确认 `running`。如果首次检查在这 2 秒内发出，即使 Docker 延迟返回，Agent 也会在观察期结束后重新核对容器、进程启动时间、资源和端口。暂停、自动重启或观察期内进程被替换会报告错误。遇到退出或自动重启时，可从错误中的 `exitCode`、`oomKilled`、`restartCount` 排查原因。Docker 继续按 `unless-stopped` 自动重启。运行回执只反映最后一次检查时的状态，游戏是否已加载存档并接受连接还需单独验证。

同一部署命令改版本号即可升级。安装器保留现有配置和 Docker 卷，停止旧进程后切换版本；启动失败尝试回退。修改主控地址或节点凭证需要管理员编辑原配置，升级参数不会覆盖已有配置。旧发布目录保留，不自动删除。

不要把 Docker socket 暴露给容器，也不要把 Agent 节点凭证分发给终端客户。节点失联不表示已隔离；带数据迁移前必须先阻断旧节点写入、备份并验证恢复。

真实 Docker 的镜像拉取、端口发布、启动/停止、卷保留和重启恢复必须在部署目标验证；仓库协议测试不会替代真实宿主机测试。
