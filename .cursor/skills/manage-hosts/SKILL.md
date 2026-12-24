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

观测任务：

```bash
* * * * * flock -w 0 /tmp/coord-observe.lock python3 <管理目录>/agent-coord/coord.py observe-self >/dev/null 2>&1
```

7. 再跑一次该组 `status`，确认新机器出现在看板上，并且不是“未知”。
8. 告诉用户：加了哪几台、去掉了哪几台、看板上的状态。旧机器上若还有别人的租约或进程，一并说明，但不要去停。

## 冻结或解冻

用户只要暂时不用某台时，把该条改成 `"frozen": true` 或 `"frozen": false`，不要删条目。改完看一次该组看板。

## 加一个新组

新建 `<管理目录>/agent-coord/pool_<组名>.json`，组名用小写字母、数字和短横线。然后按上面的步骤把机器写进去。

## 仓库里的资源池

本仓库里的 `pool_*.json` 只是模板。现场机器名单写在 `<管理目录>/agent-coord/` 的对应池文件里，不要把现场地址提交回仓库。
