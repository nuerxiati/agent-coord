---
name: manage-hosts
description: Add, replace, freeze, or remove shared machines in a group's pool file. Use when the user asks to add hosts, replace hosts, remove hosts, freeze a machine, or otherwise manage the machine pool as an administrator.
---

# 管理共享机器

用户以管理员身份要求加减、替换或冻结机器时，按本说明做。普通领机器、跑训练仍只遵守 `RULES.md`，不要改 `pool_*.json`。

`<管理目录>/agent-coord/` 就是当前这份 `coord.py` 所在目录。先问清或确认这个路径，以及要改的是哪一组。不要写进别人的目录。

## 必须遵守

- 先读 `<管理目录>/agent-coord/RULES.md`，再跑 `groups` 和该组看板。
- 不要把口令、密钥、token 写进 `<管理目录>/agent-coord/` 或本仓库。
- 登录用当前环境已经配好的方式。用户给了临时口令，只用来登录，不要落盘。
- 不要杀别人的进程或容器，不要替别人释放租约，除非用户明确要求。
- 去掉或替换一台机器前，先看它有没有未结束的租约。有租约就告诉用户，不要动那台机器上的进程。
- 同一台机器不要写进两个组的池。
- 用户明确要求多个组共用一台机器时，用「跨组共用机器」的写法，不要只复制普通条目。

## 加机器或换机器

1. 看该组看板和 `<管理目录>/agent-coord/pool_<组名>.json`，确认要留下的机器、要拿掉的机器。
2. 登录新机器，记下：
   - `hostname`，用作 `id`
   - 登录地址，写入 `ssh`
   - 训练网地址，写入 `node_ip`
   - `npu-smi` 看到的卡数和型号
   - 共享盘是否已挂上，以及 `<管理目录>/agent-coord/` 是否看得到
3. 新机器必须能挂上同一块共享盘，并且能跑 `python3` 和 `npu-smi`。缺这些就停下来告诉用户。
4. 更新 `<管理目录>/agent-coord/pool_<组名>.json`：
   - 每台保留 `id`、`ssh`、`node_ip`、`user`、`npus`、`model`、`frozen`
   - 换机器就删掉旧条目，写入新条目
   - 不要把示例地址留在池里
5. 在新机器上执行：

```bash
python3 <管理目录>/agent-coord/coord.py observe-self
```

6. 给新机器加上每分钟观测。已有同样任务就不要重复加：

```bash
crontab -l
```

观测任务（cron 的 PATH 默认找不到 `npu-smi`，必须带上 PATH）：

```bash
* * * * * PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin flock -w 0 /tmp/coord-observe.lock python3 <管理目录>/agent-coord/coord.py observe-self >/dev/null 2>&1
```

7. 再跑一次该组 `status`，确认新机器出现在看板上，并且不是“未知”。
8. 告诉用户：加了哪几台、去掉了哪几台、看板上的状态。旧机器上若还有别人的租约或进程，一并说明，但不要去停。

## 跨组共用机器

多个组都要长期排队用同一台机器（整机独占互斥）时：

1. 先确认该机器在各组都没有未结束租约，也没有未登记占用。
2. 在每个相关组的 `pool_<组名>.json` 里写同一个条目，必须满足：
   - `id`、`ssh`、`node_ip` 在各池里完全一致
   - 每一条都带 `"shared": true`（只写进一个池的不要加，或者普通池里不要写这台）
   - 漏标 `"shared": true` 的池会让校验报错，这是为了防止没互斥就被两边同时分出去
3. 在这台机器上执行一次 `observe-self`（不带 `--group` 也可以，程序会自动把观测写进所有包含它的共享池），并确认上面的每分钟 cron 已配好。
4. 分别执行每个相关组的 `status` 多跑两遍，确认这台机器在各组看板上都不是“未知”。
5. 各组照常带自己的 `--group <组名>` 排队。同一时刻只有一个组能领到这台机器；被另一组领走时，看板会显示 `[租约中]` 和 `来自 <组名>`。
6. 只想让某一个组暂时不用这台：只把该组池里这条改成 `"frozen": true`，不要影响其他组。

## 冻结或解冻

用户只要暂时不用某台时，把该条改成 `"frozen": true` 或 `"frozen": false`，不要删条目。改完看一次该组看板。

## 加一个新组

新建 `<管理目录>/agent-coord/pool_<组名>.json`，组名用小写字母、数字和短横线。然后按上面的步骤把机器写进去。

## 仓库里的资源池

本仓库里的 `pool_demo.json` 只是模板，使用时改名为 `pool_<组名>.json`。现场机器名单写在 `<管理目录>/agent-coord/` 的对应池文件里，不要把现场地址提交回仓库。
