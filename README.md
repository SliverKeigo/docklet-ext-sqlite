# docklet-ext-sqlite

Docklet 的 SQLite 3 驱动，通过 `rusqlite`（`bundled`）内置最新 SQLite 引擎，无需额外安装系统库。覆盖 macOS（arm64 / x64）、Linux（x64）与 Windows（x64）。

可在 Docklet 的「设置 → 驱动」中手动下载安装或升级，也可以本地构建后选择「从目录安装…」。

驱动作为独立进程运行，实现 [docklet-driver-api](https://github.com/SliverKeigo/docklet-driver-api) 协议，支持：

- 本地 SQLite 文件与 `:memory:` 内存库，支持只读模式打开（免密码直连）
- `sqlite_master` 与 `PRAGMA` 元数据读取（表、视图、列、索引、外键、触发器、DDL 与导出）
- 查询执行、`InterruptHandle` 取消与手动提交 / 自动提交事务管理

## 开发

```sh
cargo test
./scripts/package.sh    # 打包到 dist/sqlite，可在 Docklet 设置里「从目录安装」
```

## 发布

同步更新 `Cargo.toml` 与 `manifest.json` 中的 `version`，推送后打 tag `v<version>`。GitHub Actions 会构建多平台安装包并连同 `driver.json` 发布到 Releases。

## License

MIT OR Apache-2.0
