# custom 分支开发说明

`custom` 是实际部署使用的 CloudSync 写回版本（当前线上镜像 `openlist:v4.2.10-cloudsync.snapshot.1`，revision `64fbdf11`）。
`main` 保持跟随 OpenList 上游；CloudSync 写回、115 清单对账、发布流水线等自定义改动集中在 `custom`。

## 一、核心自定义功能

### 1. WebDAV CloudSync 写回（Writeback）
- `internal/writeback/` 与 `internal/model/webdav_writeback*.go`：实现写回任务、历史记录、管理接口与远程索引。
- 支持手动 Cloud Sync 清单对账（inventory reconciliation）：先暂存待收集清单再与远端比对（`feat(reconciliation): stage collection before remote compare`）。
- WebDAV 对账锁分支修复、对账任务状态清理、可配置的监控刷新与按文件展示 provider 上传耗时。

### 2. 115 驱动与清单校验
- `drivers/115/`、`drivers/115_open/` 修复清单驱动校验与任务状态清理，写入相关测试。

### 3. 管理员与镜像发布定制
- 允许管理员创建管理员账号（含角色处理测试），并锁定对应前端版本。
- `publish-cloudsync-docker.yml`：CI 按已验证提交锁定镜像来源、按精确 digest 推广合格镜像；镜像版本资格验证使用隔离可写应用数据运行候选版，入口脚本调用版本校验。

## 二、分支与版本对应
| 分支 | 用途 |
|---|---|
| `main` | 跟随 OpenList 上游 |
| `custom` | CloudSync 写回 + 对账 + 线上发布 |

线上镜像 revision 与 `custom` 历史提交对应；更新时以镜像 tag/digest 核对。
