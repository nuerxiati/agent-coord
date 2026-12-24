# 多agent协同管理机器

## 共享机器使用说明

一套程序、共享盘上的几张表、各人的 agent：谁占着哪台都写在表里，agent 按表领取。短规则见同目录 RULES.md。

可用机器资源和登录方式，默认哪台空闲就用哪台。建议每台都备好环境，减少排队时长。如果要用特定机器，直接跟 agent 说即可。

给 agent 留一句：* 用到这些机器时先读 <管理目录>/agent-coord/RULES.md 并遵守，工号是 <工号>。* 任务用自然语言说即可。

看占用时，跑下面这条指令（最好在每台机器上都跑一遍，否则其他机器的状态如果过期，可能会显示为未知）：

`python3 <管理目录>/agent-coord/coord.py --group <组名> status`

要把某台暂时移出分配，改 `<管理目录>/agent-coord/pool_<组名>.json` 里的 `"frozen": true`。

## 使用

下载本仓库，在共享盘上建 `<管理目录>/agent-coord/`，把文件放进去。不要用别人已经在用的目录。之后在挂了这块盘的机器上，用 `<管理目录>/agent-coord/coord.py`。

新部署时，管理员把示例文件 `pool_demo.json` 改名为 `pool_<组名>.json`，用实际机器信息替换示例。每组一份文件，组名以小写字母开头，只含小写字母、数字和短横线，最多 32 个字符。每台机器只能属于一个组。实际配置留在共享盘。

在管理目录的 `agent-coord` 下运行 `python3 coord.py groups` 查看组名。各组的租约、任务和看板保存在 `groups/<组名>/`。

旧部署如果只有 `pool.json`，仍可沿用不带 `--group` 的命令。只要存在分组配置，程序就会忽略 `pool.json`。升级时不要直接复制示例文件。若要保留根目录下的旧租约，将旧配置改名为对应的分组配置，并在根目录的 `legacy_group` 文件中写入该组名。请在该组首次初始化前完成这两步。

管理员要加减机器时，让 agent 按项目里的 skill 处理。

## 领机器

在挂了共享盘的机器上：

```bash
python3 <管理目录>/agent-coord/coord.py --group <组名> hello --owner <工号> --purpose "<在做什么>"
python3 <管理目录>/agent-coord/coord.py --group <组名> run --owner <工号> --purpose "<在做什么>" --nodes <台数> --hours <小时> -- <命令>
python3 <管理目录>/agent-coord/coord.py --group <组名> release --owner <工号> --lease <租约号>
```

没拿到租约不要启动训练。不要改 `coord.py`、`RULES.md`、`pool_<组名>.json`，不要把口令写进这个目录。
