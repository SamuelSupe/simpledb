# SimpleDB 中英文官网

[中文官网](https://samuelsupe.github.io/simpledb/) 和 [English](https://samuelsupe.github.io/simpledb/en/) 包含首页、架构说明、开发文档和版本更新摘要。导航栏的语言切换链接保留当前页面、文档章节或架构部署模式。官网与数据库内置的 Studio（`/ui`）及 API 浏览器（`/v1/docs`）分开构建。

## 本地构建与预览

需要 OrbStack Ubuntu 中的 Node.js 20+、npm 和 Python 3。在仓库根目录执行以下命令。

```sh
orb -m ubuntu sh -lc 'cd website && npm ci && npm run build'
orb -m ubuntu sh -lc 'cd website && npm run preview'
```

用 Chrome 打开 [http://localhost:4270/](http://localhost:4270/)。修改内容后重新执行构建并刷新页面。站内搜索通过 HTTP 按需加载静态索引，直接双击 HTML 文件无法使用搜索。

## 内容与发布

- 首页使用 `assets/video/simpledb`（中文）和 `assets/video/simpledb-en`（英文，美元转账示例）两组文件。每组包含一张 WebP 封面和一段带配音、内嵌字幕的 90 秒 720p MP4（H.264/AAC）。点击封面后才加载视频，关闭播放器会停止播放。更新影片时请同步核对两种语言的封面、时长和转账币种。
- `src/layout.mjs` 从根目录的 `Cargo.toml` 读取源码版本。正式版入口始终链接到 GitHub Releases。
- `src/architecture.mjs` 生成集群和单机拓扑，`src/architecture-paths.mjs` 维护可展开的读写与恢复步骤。示例端口和组成员对应[集群示例清单](../deploy/native/cluster.example.json)，Leader 位置仅为示例。
- 架构页的单组写入、跨组转账、同步提交和快照点查均为教学动画。点击「播放演示」后可暂停、重播或用左右方向键逐步查看。切换语言保留当前场景。系统开启减少动态效果时展示完整静态图，也可用 `?motion=static` 预览。步骤与图形分别维护在 `src/architecture-scenes.mjs` 和 `src/architecture-graphics.mjs`。
- `src/docs.mjs` 根据 [中文手册](../docs/USER_GUIDE.md) 和 [英文手册](../docs/USER_GUIDE_EN.md) 的章节号生成各主题页面和独立的搜索索引。`content/` 中包含双语入门教程与 MySQL 代理说明。
- [三节点性能对比](../docs/BENCHMARK_V2.5.3.md)和[英文版](../docs/BENCHMARK_V2.5.3_EN.md)共用[测试记录](../docs/BENCHMARK_V2.5.3.json)（历史 [v2.5.2](../docs/BENCHMARK_V2.5.2.md) 与 [v2.5.1 报告](../docs/BENCHMARK_V2.5.1.md) 保留在 `docs/` 中）。报告对应固定版本，更新站点版本时不要改写历史测试结果。
- 中文版直接收录 [集群指南](../docs/NATIVE_CLUSTER.md) 和 [运维指南](../docs/NATIVE_OPERATIONS.md)。英文版对应 `content/cluster.en.md` 和 `content/kubernetes.en.md`，其中演练记录有所精简。构建会核对两种语言的页面路径和章节锚点，调整标题顺序时还需核对章节含义及引用。
- `src/changes.mjs` 维护中英文版本摘要，日期取自 [更新日志](../CHANGELOG.md)。新增版本时补充对应摘要与指南链接。
- `assets/` 包含手绘 SVG、样式与交互脚本。字体及许可文件在构建时从本地 npm 依赖复制，站点运行时无需 CDN。

GitHub Pages 从 `gh-pages` 分支根目录发布。更新官网时，先在 OrbStack 内构建并核对预览，再将 `dist/` 下的内容同步到该分支根目录，保留 `.nojekyll` 文件。推送后检查 [Pages 部署记录](https://github.com/SamuelSupe/simpledb/deployments/github-pages) 和线上页面。`main` 更新不会自动发布官网。

也可将 `dist/` 的内容放入其他静态站点根目录或子目录，保留目录结构，并启用 `index.html` 默认页。不需要服务端路由或数据库连接。快速开始中指向端口 8000 的链接需要读者先启动本地 SimpleDB。
