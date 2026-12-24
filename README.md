# 多agent协同管理机器

## 共享机器使用说明

一套程序、共享盘上的几张表、各人的 agent：谁占着哪台都写在表里，agent 按表领取。短规则见同目录 RULES.md。

可用机器资源和登录方式，默认哪台空闲就用哪台。建议每台都备好环境，减少排队时长。如果要用特定机器，直接跟 agent 说即可。

给 agent 留一句：* 用到这些机器时先读 <管理目录>/agent-coord/RULES.md 并遵守，工号是 <工号>。* 任务用自然语言说即可。

看占用时，跑下面这条指令（最好在每台机器上都跑一遍，否则其他机器的状态如果过期，可能会显示为未知）：

`python3 <管理目录>/agent-coord/coord.py --group <组名> status`

在管理目录的 `agent-coord` 下运行 `python3 coord.py groups` 查看组名。

## 使用

见[DEPLOYMENT.md](./DEPLOYMENT.md)

## 领机器

在挂了共享盘的机器上：

```bash
python3 <管理目录>/agent-coord/coord.py --group <组名> hello --owner <工号> --purpose "<在做什么>"
python3 <管理目录>/agent-coord/coord.py --group <组名> run --owner <工号> --purpose "<在做什么>" --nodes <台数> --hours <小时> -- <命令>
python3 <管理目录>/agent-coord/coord.py --group <组名> release --owner <工号> --lease <租约号>
```

没拿到租约不要启动训练。不要改 `coord.py`、`RULES.md`、`pool_<组名>.json`，不要把口令写进这个目录。

## 获得租约时发邮件（可选）

在 `run` 的 `--` 前加 `--email`，或在 `submit` 时指定一个邮箱。支持 `@huawei.com` 和 `@h-partners.com`。程序自动读取共享配置，无需设置环境变量。不填邮箱就不发邮件。

```bash
python3 coord.py --group demo run --owner 12345 --purpose "测试" --hours 1 --email user@huawei.com -- <命令>

# 分步操作时，提交只登记邮箱，等 wait 或 acquire 领到租约才发信
python3 coord.py --group demo submit --owner 12345 --purpose "测试" --hours 1 --email user@huawei.com
python3 coord.py --group demo wait --owner 12345 --task <提交时返回的任务号>
```

邮件包含租约号、获得时间和台数。不发送任务描述、登录地址或 IP。每份新租约只尝试发送一次，重复领取和续租不会重发。通知表示已经分配机器，命令是否启动成功请查看运行日志。通知失败不影响租约，也不会自动补发。

排队期间，收件地址以明文保存在共享盘的任务 JSON 中，有读取权限的人可见。发放租约或取消任务时会移除地址。命令行和 shell 历史也可能保留邮箱。
