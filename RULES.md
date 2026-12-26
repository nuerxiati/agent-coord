# 共享机器

这些机器是多人共用的。先看占用，领到租约再开始，用完释放。

先看有哪些组，再按用户说的组去排：

```bash
python3 /mnt/share/agent-coord/coord.py groups
```

看板列出该组每台机器和状态。未知不要当成空闲。已冻结、未登记占用的机器不要用，也不要停上面的进程或容器。不要改 `pool_*.json`、`coord.py` 和这份规则。不要把口令、密钥、token 写进这个目录，登录用当前环境里已经配好的方式。

`hello` 用来登记，不领机器。排队就挂着 `run`，不要自己去睡；默认最多等 1 小时，不够就把 `--timeout` （秒）加大。只提交、没有接着领的任务不占机器。`--nodes` 是要几台整机，`--hours` 是预计占用；没人指定时按任务估算。用户点名了哪几台才加 `--hosts`，写 `node_ip` 或 `ssh`，多台用逗号隔开。不加 `--nodes`（或 `--nodes` 等于列表台数）就是全都要，顺序为主从顺序；给了 `--nodes` 且小于列表台数（如 `--hosts a,b --nodes 1`）表示只从这几台里按顺序优先挑够 `N` 台空闲的，不够就排队，不会用列表外的机器。没点名就不要自己加 `--hosts`，机器由调度分配。预计时间给调度和看板用，到点不会停命令。`--` 后面放一条会跑到训练结束的命令，它在执行 `coord.py` 的这台机器上运行，结束才释放。已经领到租约、想交还时用 `release`。命令都带 `--group <组名>`。用户没说组，先问。

领到的机器以租约顺序为准，写在 `SSH_HOSTS` 和 `NODE_IPS` 里，两者一一对应。第一台是 Ray 主节点：`RAY_HEAD` 是它的 `node_ip`，`RAY_HEAD_SSH` 是登录地址。其余是从节点，在 `RAY_WORKERS` 和 `RAY_WORKER_SSH` 里，顺序同样对应。这些值会打印出来，`run` 启动的命令也能从同名环境变量读到。先登录主节点启动 head，Ray 地址用 `RAY_HEAD`；再登录各从节点加入这个地址。不要另选主节点。`node_ip` 给 Ray / HCCL，`ssh` 只用来登录。

用户要求领到机器时发邮件，就在 `run` 的 `--` 前加 `--email user@huawei.com`，把示例地址换成用户指定的邮箱。只支持一个 `@huawei.com` 或 `@h-partners.com` 地址。地址缺失或不受支持时，先向用户确认，不要根据工号猜邮箱。用户没要求通知就省略 `--email`。

分步领取时把 `--email` 加在 `submit` 上，后续 `wait` 或 `acquire` 不用再加。通知配置和令牌由管理员维护，agent 无需读取或传递令牌。新租约只尝试通知一次。邮件失败时告知用户，照常使用已发放的租约，不要为补发邮件重新排队。

在挂了 `/mnt/share` 的机器上执行：

```bash
python3 /mnt/share/agent-coord/coord.py --group <组名> status
python3 /mnt/share/agent-coord/coord.py --group <组名> hello --owner <工号> --purpose "<在做什么>"
python3 /mnt/share/agent-coord/coord.py --group <组名> run --owner <工号> --purpose "<在做什么>" --nodes <台数> --hours <小时> -- <命令>
python3 /mnt/share/agent-coord/coord.py --group <组名> release --owner <工号> --lease <租约号>
```
