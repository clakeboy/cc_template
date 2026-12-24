# AGENTS.md

本文件是本项目的 AI 开发规范。在此仓库中修改代码前，请先阅读本文件并遵守以下约定。

> 目录名称说明：模板源码中前端目录名为 `cc_react`，生成项目后为 `frontend`。本文档统一写作 `frontend`，在模板仓库中请对应到 `cc_react`。后端 Go module 名以 `go.mod` 为准（模板中为 `cc_template`）。

## 1. 项目概览

- **后端**：Go + Gin，使用 `github.com/clakeboy/storm-rev/v2`（BoltDB）作为嵌入式数据库，不依赖外部数据库服务。
- **前端**：React 18 + TypeScript + Vite 5，使用 `react-router-dom`（HashRouter）和内部组件库 `@clake/react-bootstrap4`。
- **形态**：前后端同仓，前端构建产物输出到根目录 `assets/html/`。
- **入口**：后台管理页 `manage.html`（`src/main.tsx`），H5 页 `app.html`（`src/app.tsx`）。
- **公共库**：`github.com/clakeboy/golib`（响应封装、工具、认证 Cookie 等）。

## 2. 目录结构

| 路径 | 职责 |
| --- | --- |
| `main.go` | 程序入口，初始化配置、BDB、HTTP 服务 |
| `command/` | 命令行参数（`--debug`、`--config`、`--cross`、`--pprof` 等） |
| `common/` | 全局对象 `Conf`、`BDB`、`MemCache`、`DBMap`、`GetDB`，YAML 配置结构 |
| `models/` | 数据模型（`XxxData`）、模型操作（`XxxModel`）、通用查询 `CommonModel[T]` |
| `controllers/` | 业务控制器，方法名必须以 `Action` 开头；初始菜单在 `controllers/setup/menu.json` |
| `router/` | `httpserver.go` 路由与中间件，`path.go` 的 `GetController` 控制器注册 |
| `middles/` | Gin 中间件：Cookie、缓存、日志、恢复、静态缓存等 |
| `components/` | 后端业务组件（如登录态解析 `AuthAccount`） |
| `frontend/` | 前端工程（模板中为 `cc_react`） |
| `dev.conf` | 开发环境 YAML 配置 |
| `assets/html/` | 前端构建产物（忽略提交） |
| `db/` | BoltDB 数据文件与索引（忽略提交） |

本地数据库文件、`*.pid`、`node_modules`、`assets/html`、`publish`、`temp` 等已在 `.gitignore` 中忽略，不要提交或手工改动。

## 3. 常用命令

后端（仓库根目录）：

```bash
go run . --debug --config=./dev.conf   # 开发运行，端口见 dev.conf（默认 12333）
go build ./...                          # 编译检查
```

前端（`frontend/` 目录，包管理器为 yarn）：

```bash
yarn dev      # Vite 开发服务，代理 /serv、/front 到 localhost:12333，自动打开 manage.html
yarn build    # tsc 类型检查 + 使用 vite.main.config.ts 构建到 ../assets/html
yarn go-run   # 启动后端（等价于在根目录 go run ./main.go --debug --config=./dev.conf）
```

联调时先启动后端，再启动前端开发服务。

## 4. 后端开发规范

### 4.1 新增业务模块标准流程

1. `models/`：新增 `XxxData` 结构体与 `XxxModel`。
2. `controllers/`：新增 `XxxController`，实现 `ActionXxx` 方法。
3. `router/path.go`：在 `GetController` 的 `switch` 中注册控制器名称。
4. `controllers/setup/menu.json`：如为后台新增菜单，补充菜单项（`link` 指向前端页面路径）。
5. `frontend/`：新增对应页面（见第 5 节）。
6. 按第 4.7 节同步权限目录、页面依赖和操作入口，用非 1 号组的后台账号验证授权与拒绝两种结果。

### 4.2 控制器与接口

- 路由：`POST /serv/:controller/:action`，请求体为 JSON，响应由 `components.CallAction` 统一封装为：

  ```json
  { "status": true, "data": {}, "msg": "ok" }
  ```

- Action 命名：URL 中的 `action` 经 `Under2Hump` 转为方法名。`query` → `ActionQuery`，`reload_setup` → `ActionReloadSetup`。
- 常用签名：

  ```go
  func (x *XxxController) ActionQuery(args []byte) (*models.QueryResult[models.XxxData], error)
  func (x *XxxController) ActionSave(args []byte) error
  ```

  用 `(T, error)` 返回业务数据，用 `(args []byte) error` 表示只关心成功/失败；错误信息用中文，前端会直接展示 `msg`。
- 控制器构造器：`NewXxxController(c *gin.Context) *XxxController`，在 `router/path.go` 的 `GetController` 中加入 `case`。
- 必须先在构造器中处理权限，参考 `controllers/account.go`：

  ```go
  func NewXxxController(c *gin.Context) *XxxController {
      acc := AuthAccountLogin(c)
      if acc == nil || acc.Manage != 1 {
          c.Redirect(http.StatusFound, "/404")
          return nil
      }
      return &XxxController{c: c, acc: acc}
  }
  ```

  所有后台管理接口都要校验登录与管理员身份，不能信任前端传入的用户身份。后台业务接口还须通过 `RequirePermission` 校验用户组方法权限，接入步骤见第 4.7 节。

### 4.3 模型与数据库

- 数据模型示例：

  ```go
  type XxxData struct {
      Id           int    `storm:"id,increment" json:"id"`
      Name         string `storm:"index" json:"name"`
      CreatedDate  int64  `json:"created_date"`
      ModifiedDate int64  `json:"modified_date"`
  }

  type XxxModel struct {
      Table string `json:"table"`
      CommonModel[XxxData]
  }

  func NewXxxModel(db *storm.DB) *XxxModel {
      if db == nil {
          db = common.BDB
      }
      return &XxxModel{
          Table: "xxx",
          CommonModel: CommonModel[XxxData]{
              Order: "DESC",
              Node:  db.From("xxx"),
          },
      }
  }
  ```

- tag 约定：`storm:"id,increment"` 主键；需要条件筛选/排序的字段加 `storm:"index"`；JSON tag 使用 `snake_case` 且前后端保持一致。
- 模型方法统一使用 `NewXxxModel(nil)` 获取默认数据库；多数据库场景通过 `common.GetDB` 和 `common.Conf.BDB.List` 处理，不要自行 `storm.Open`。
- 时间统一存 Unix 秒（`time.Now().Unix()`）；密码使用 `utils.EncodeMD5`，对外返回时清空 `Passwd`。
- 新增记录设置 `CreatedDate`/`CreatedBy`，更新记录只改必要字段并设置 `ModifiedDate`/`ModifiedBy`，参考 `ActionSave` 的实现方式。
- `CommonModel[T]` 提供 `GetById`、`Query`、`List`、`UpdateMany`、`GetSum`、`Reindex`；排序通过 `SetOrder(field, "ASC" | "DESC")`。
- `List`/查询在无数据时可能返回 `storm.ErrNotFound`，需要按业务容忍该错误（参考 `controllers/menu.go`）。
- 修改了带 `storm:"index"` 的模型字段或数据后需重建索引（`Reindex`），前端已有“重建索引”入口模式。

### 4.4 查询与分页

- 列表接口统一接收：

  ```json
  { "query": [{ "name": "Name", "type": "eq", "value": "admin" }], "page": 1, "number": 30 }
  ```

- `name` 必须是 Go 结构体字段名（大驼峰，如 `Name`、`CreatedDate`），不是 JSON 字段名。
- `type` 支持：`eq`、`re`（自动加 `^` 前缀）、`lt`、`lte`、`gt`、`gte`、`in`、`ne`。
- 条件解析必须调用 `ExplainQueryCondition(params.Query, new(models.XxxData))`，传入模型零值以归一化类型，否则 JSON 数字（float64）与索引整数 token 不一致会导致索引查询失配。
- 分页 `page` 从 1 开始；返回 `*models.QueryResult[T]` 即 `{ "list": [], "count": 0 }`。

### 4.5 配置

- 所有服务端配置使用 YAML 配置文件（开发 `dev.conf`，生产 `main.conf`，通过 `--config` 指定），不新增环境变量。
- 新增配置项时同步更新 `common/conf.go` 中的结构体、默认配置文本以及 `dev.conf` 示例。
- 调试日志使用 `common.DebugF`，仅在 `--debug` 下输出。

### 4.6 中间件与路由

- 已启用 `Logger/Recovery/Cache/BoltDatabase/Cookie/StaticCache/gzip`，注册顺序在 `router/httpserver.go`。
- 新增全局中间件在 `router/httpserver.go` 的 `Init` 中注册；注意不要破坏已有 Cookie、静态缓存和跨域逻辑。
- 菜单权限变更后需清理 `common.MemCache` 中的 `grp_*` 缓存（参考 `deleteMenuCache`）。

### 4.7 用户组权限接入与更新（新增或修改后台功能时必查）

用户组编辑页通过 `/serv/login/access` 获取后端方法目录，结合 `frontend/src/common/Permission.ts` 中的页面和功能定义生成选项。数据库中的 `GroupData.MenuList`、`Actions`、`Features` 保存各组的授权结果。新增选项无需手改数据库，也无需在 `manage/group/Permissions.tsx` 中逐项添加复选框。

#### 新增订单模块示例

1. **注册 Controller**：在 `router/path.go` 的 `GetController` 添加 `case "order"`，返回 `controllers.NewOrderController(c)`。同时在 `controllers/permission.go` 的 `buildCatalog()` 类型表添加 `"order": (*OrderController)(nil),`。两处名称必须一致。漏登记目录会导致接口被拒绝，即使是 1 号组也无法调用。
2. **新增 Action**：已登记的 Controller 会在后端启动时通过反射收集 `ActionXxx` 方法。例如 `ActionQuery`、`ActionExportFile` 自动生成 `order/query`、`order/export_file`。只新增方法时，重新构建并重启后端、刷新权限页即可看到接口。业务接口不得加入跳过用户组校验的 `sessionActions`。GET 下载方法须无参数、无返回值。
3. **接入页面**：新增 `frontend/src/manage/order/List.tsx`，菜单 `link` 使用 `/order/list`。更新 `controllers/setup/menu.json` 供新安装使用。已有部署通过“系统菜单管理”补充菜单，避免用“重载初始菜单”覆盖已有配置。
4. **登记前端权限**：在 `frontend/src/common/Permission.ts` 的三个现有对象中分别加入以下条目。

   ```ts
   // controllerLabels 中的控制器显示名
   order: '订单管理',

   // pageActions 中的页面路径和打开页面必需的接口
   '/order/list': ['order/query'],

   // features 中的功能标识、显示名及全部依赖接口
   'order.edit': ['修改订单', 'order/find', 'order/save'],
   'order.export': ['导出订单', 'order/export_file'],
   ```

   功能标识以控制器名加点开头，接口使用 `控制器/方法`，不带 `/serv/` 或 `/front/`。页面路径与菜单保持一致，不含查询参数。漏配 `pageActions` 时，前端只按菜单判断该页面。当前“查看列表”按控制器汇总所有页面依赖，需要精细授权时逐个勾选方法。

5. **控制操作入口**：在页面组件顶层调用 `useCan()`，同时覆盖按钮、右键菜单、快捷键、拖放等入口。例如在订单列表组件中使用以下写法。

   ```tsx
   import { useCan } from '../../common/Permission'

   // 在组件函数内获取权限判断函数
   const can = useCan()

   // 在返回的 JSX 中控制导出按钮
   {can('order.export') && <Button onClick={exportOrders}>导出订单</Button>}
   ```

   `useCan` 同时检查功能标识和依赖接口。若新增与修改共用 `order/save`，两个按钮可分别隐藏，但接口授权仍然共享。需要在后端分别限制时，拆分 Action 或在服务端按操作校验权限。

#### 发布和验收

- **已有用户组**：在“用户组管理 → 修改”选择菜单、列表接口和功能。勾选功能会补齐依赖接口，取消功能会保留接口。撤权时检查具体方法和 `order/*`。整组控制器授权自动覆盖未来新增的方法，不会自动勾选新页面功能。
- **改名或删除**：同步检查路由、目录、前端依赖、调用点及已有组授权。旧接口标识可能导致保存用户组失败，变更前先迁移或清除旧授权。
- **验证**：运行 `go build ./...`、`go test ./router -run TestGroupPermissions -count=1` 和前端 `yarn build`。用 `Manage == 1` 且不属于 1 号组的账号验证菜单、直接访问页面和按钮。只授予列表权限时，应能查询且不能导出，直接请求未授权业务接口应返回 403。再验证授权后可用、撤权后下一次请求被拒绝。刷新页面检查前端变化。

## 5. 前端开发规范

### 5.1 目录与页面路由

- `src/main.tsx` 后台入口，挂载 `src/components/App.tsx`；`src/app.tsx` H5 入口，挂载 `src/components/H5App.tsx`。
- 后台页面放在 `src/manage/`，H5 页面放在 `src/app/`（按需创建）；每个页面默认导出 React 组件。
- 路由采用 HashRouter，页面由菜单 `link` 驱动，`Loader` 按 URL 路径动态加载：

  | URL | 加载文件 |
  | --- | --- |
  | `/` | `src/manage/Main.tsx` |
  | `/account/list` | `src/manage/account/List.tsx` |
  | `/user_manage/detail` | `src/manage/user_manage/Detail.tsx`（路径段下划线转大驼峰） |

  H5 通过 `GetApp` 按同样规则匹配 `src/app/**/*.tsx`。

- 页面 props 由框架传入 `setTitle`、`query`、`user` 等（`Loader` 透传）；进入页面时调用 `props.setTitle?.(页面标题)`，参考 `manage/account/List.tsx`。
- 后台由 `components/App.tsx` 调用 `/serv/login/access` 获取菜单和权限，过滤后传给 `components/Left.tsx`。菜单由 `controllers/setup/menu.json` 初始化，页面权限按第 4.7 节接入。

### 5.2 请求与数据类型

- 统一使用 `src/common/Fetch.ts` 的 `Fetch` 发起 POST 请求：

  ```ts
  Fetch('/serv/acc/query', { page, number, query }, (res: Response) => {
      if (res.status) {
          // res.data
      } else {
          modal.current?.alert('获取数据出错：' + res.msg);
      }
  });
  ```

- 响应类型 `Response` 与查询条件 `Condtion` 定义在 `src/common/Common.ts`：`{ status, data, msg }`；`Condtion.name` 同样使用 Go 结构体字段名。
- 字段 JSON 使用 `snake_case`，与后端模型 JSON tag 保持一致；新增模块时在后端模型和前端 `interface` 中同步字段。
- 文件下载、上传等特殊接口沿用对应模块的既有实现方式，不要绕过统一封装随意拼 URL。

### 5.3 页面与组件

- UI 组件优先使用 `@clake/react-bootstrap4`（如 `Card`、`Button`、`Table`、`TableHeader`、`Pagination`、`Form`、`Input`、`CDropdown`、`CKModal`、`Modal`、`Icon`、`Theme`、`Load`），布局使用 Bootstrap 5 工具类；不要引入其他 UI 组件库。
- 列表/编辑页遵循现有模式：
  - `manage/<module>/List.tsx`：`Card` + 查询表单 + `Table` + `Pagination` + `Modal ref`，新增/编辑通过 `modal.current?.view({ content: <Loader loadPath="/xxx/edit" import={GetModules} .../> })` 加载 `Edit.tsx`。
  - `Edit.tsx`：通过 props 接收 `id`、`callback`、`parent`、`random`；保存用 `Form ref` 的 `check()` 校验后调用 `/serv/.../save`，成功后关闭弹窗并刷新列表。
- 处理响应时，`res.msg` 为 `storm` 的 `not found` 表示无数据，列表页应置为空列表而不是报错（参考现有 `List.tsx`）。
- 时间展示统一使用 `dayjs.unix(秒)` 格式化。
- 图标使用 FontAwesome 名称（如 `icon="user"`）；静态资源在 `public/`，不要重复引入 CDN。
- 类型尽量显式声明 `interface`/`Props`；新代码避免滥用 `any`，但保持与所在文件风格一致。

### 5.4 样式与国际化

- 样式使用 Less，新增样式放在 `src/assets/css/`，按模块建文件并由组件或入口引入；主题色和主题类统一走 `src/common/Theme.ts` 与 `themes.less`，不要硬编码与主题冲突的颜色。
- 框架公共文案使用 `t()`（i18next）；新增 key 必须同时写入 `src/i18n/lang/zh.json` 和 `en.json`。业务页面可沿用现有直接写中文的风格，但同一模块内保持一致。

### 5.5 构建配置

- `vite.config.ts` 用于开发，`vite.main.config.ts` 用于正式构建（`yarn build` 显式指定该配置），输出目录为 `../assets/html`，`base: './'`。
- 不要随意修改构建输出目录、入口文件名（`manage.html`/`app.html`）、`publicDir` 或把 bootstrap 从 external 中移除——页面模板 `src/assets/template/**` 通过全局 script 引入 bootstrap。
- 修改 `src/assets/template/`、`vite.*.config.ts` 或 `package.json` 属高风险变更，除非需求明确，不要改动。

## 6. AI 工作方式与提交规范

- 修改前先阅读相关模块的现有实现，按相同模式扩展；不确定的设计先确认，不做与需求无关的重构、升级或格式化。
- 每次改动保持最小范围；不要删除或注释已有功能代码来“简化”。
- 涉及接口改动时，同步检查前端调用、模型 JSON tag、`router/path.go` 映射及菜单 `link` 是否一致。
- 变更验证：
  - 后端：`go build ./...`；如新增/修改测试，运行对应 `go test`。注意 `controllers/boltdb*_test.go` 会打开 `../db/sys.db`，不要在重要数据上直接运行。
  - 前端：在 `frontend/` 执行 `yarn build` 做类型检查与构建验证。
- 不要提交 `db/`、`assets/html/`、`publish/`、`temp/`、`*.pid`、`node_modules` 等产物或本地数据。
- Git commit message 使用中文，格式为 `类型: 简短描述`，类型使用 `新增`、`修复`、`优化`、`重构`、`移除`，并准确描述本次实际修改的功能，例如：
  - `新增: 封面生成配置功能`
  - `修复: 登录积分未到账`
  - `优化: AI 测试页模型列表`
