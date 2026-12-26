# 管理员部署说明

要把某台暂时移出分配，改 `<管理目录>/agent-coord/pool_<组名>.json` 里的 `"frozen": true`。

## 部署资源池

将本仓库克隆到共享盘上的 `<管理目录>/agent-coord/`，所有提交机使用同一份代码和配置。不要覆盖已有部署。

新部署时，管理员把示例文件 `pool_demo.json` 改名为 `pool_<组名>.json`，用实际机器信息替换示例。每组一份文件，组名以小写字母开头，只含小写字母、数字和短横线，最多 32 个字符。普通机器只属于一个组，不要同时写进两个组的池。实际配置留在共享盘。

确需让多个组长期共用同一台机器（整机独占互斥）时，在各相关组的 `pool_<组名>.json` 里写同一个条目，保持 `id`、`ssh`、`node_ip` 完全一致，并且每一条都加 `"shared": true`。缺 `shared: true` 或地址不一致会被校验拒绝。各组仍带各自的 `--group <组名>` 排队，同一时刻只分给一个组；另一组看板上显示 `[租约中]` 和 `来自 <组名>`。共享机器上的 `observe-self`（不带 `--group`）会把观测同时写入所有包含它的共享池。只想让某一个组暂停使用，可在该组把条目设为 `"frozen": true`。

各组的租约、任务和看板保存在 `groups/<组名>/`。

旧部署如果只有 `pool.json`，仍可沿用不带 `--group` 的命令。只要存在分组配置，程序就会忽略 `pool.json`。升级时不要直接复制示例文件。若要保留根目录下的旧租约，将旧配置改名为对应的分组配置，并在根目录的 `legacy_group` 文件中写入该组名。请在该组首次初始化前完成这两步。

管理员要加减机器时，让 agent 按项目里的 skill 处理。

## 租约通知（可选）

通知由领取租约的进程直接发送。以下权限适用于各提交机使用相同 UID 部署和运行 `coord.py` 的环境。若使用不同 UID，请为受信任的运行账号单独配置目录遍历和文件读取权限。

在仓库根目录运行以下命令，首次部署只需操作一次。已有配置不会被覆盖。

```bash
chmod 700 lease-notify
(umask 077 && cp -n lease-notify/config.example.json lease-notify/config.json && touch lease-notify/token)
chmod 600 lease-notify/config.json lease-notify/token
```

1. 编辑 `lease-notify/config.json`。把 `host` 改成证书覆盖的主机名或 IP，把 `cert_pem` 换成完整的公开 PEM 证书，换行写成 `\n`。保留模板中的 `"token_file": "token"` 即可。
2. 把通知服务已登记的 64 位小写十六进制令牌填入 `lease-notify/token`，末尾可有一个换行。不要填调度管理员令牌、SMTP 密码或 TLS 私钥。

程序从 `coord.py` 所在目录找到 `lease-notify/config.json`，与运行命令的工作目录、`--home` 和组名无关。`token_file` 的相对路径以配置文件所在目录为准，也支持绝对路径。每次发放需要邮件通知的新租约时都会重新读取配置和令牌。

Git 只跟踪 `lease-notify/config.example.json`。实际配置和令牌留在部署目录，请勿强制添加到 Git。所有能读取令牌的人都可以调用通知服务。轮换时更新云端摘要并原子替换共享令牌文件即可。
