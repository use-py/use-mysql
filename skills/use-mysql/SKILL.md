---
name: use-mysql
description: "当需要用 use-mysql 封装 SQLModel/SQLAlchemy MySQL 访问、使用 MysqlStore 增删改查、管理连接生命周期和 Session 事务，或在 FastAPI 应用中接入 MySQL 时使用；覆盖 MysqlStore、useMysql、Model、Field 的当前 main API 与常见坑。"
---

<!-- 可复用模板：保留下面 10 个二级标题，替换包名、版本、API 事实与示例即可。 -->

# use-mysql

基准版本：**use-mysql 当前 `main`**（commit `e73a081`，`pyproject.toml` 仍是 `0.0.5`）。Python 下限 **3.11**。
本文件以当前仓库 `src/use_mysql/__init__.py`、`pyproject.toml`、README 和 `tests/test_mysql_store.py` 为准。**PyPI 上的 0.0.5 与当前 main 不是同一元数据/功能集合**，差异见 Version & compatibility。

## When to use / When not to use

**适合使用：**

- 需要一个很薄的 SQLModel store，统一创建 engine、按需建表，并用同一入口执行 CRUD。
- 只需要按字段等值查询、按主键读取、批量创建和简单更新/删除；复杂查询愿意直接使用 `Session`。
- 应用生命周期里维护一个同步 engine，并在 FastAPI lifespan 中初始化/释放它。
- 希望复用 SQLAlchemy 连接池参数，但不需要自己写 `create_engine` 样板。

**不适合使用：**

- 需要数据库迁移、版本化 DDL、字段级 migration：包只有 `SQLModel.metadata.create_all`，没有 Alembic 或迁移能力。
- 需要 async MySQL：`MysqlStore.session()` 返回同步 SQLModel `Session`，没有 async engine 或 async session。
- 需要高级 ORM 入口（排序、分页、join、聚合、复杂 where、upsert）的一等 API：helper 没有这些参数；应使用 `store.session()` + SQLModel/SQLAlchemy。
- 需要包内 raw SQL helper：包没有提供；只能通过 `Session.exec(text(...), params=...)` 使用。
- 需要独立连接管理抽象：`MysqlStore` 只包装一个 engine；没有多个 backend、多租户连接池或自动重连策略。

## Install & prerequisites

```bash
# shell：安装当前 main；运行时依赖只有 pymysql 和 sqlmodel
pip install "use-mysql @ git+https://github.com/use-py/use-mysql.git"
```

如需安装 PyPI 发布版，改用 `pip install use-mysql`。如需固定源码版本，可在 Git URL 后追加 `@<commit>`。

预期：`pip show use-mysql` 显示 `0.0.5`。当前 main 的运行时依赖是 `pymysql>=1.1.2`、`sqlmodel>=0.0.29`；仓库测试依赖在 PEP 735 的 `test` dependency group 里，不会随普通安装带入。

前置条件：

- 当前 main 要求 Python `>=3.11`；CI 覆盖 3.11 和 3.12。
- 生产连接需要一个可访问的 MySQL 服务，并使用 `mysql+pymysql://...` URL。
- `generate_schemas=True` 会对 `SQLModel.metadata` 里已注册的全部表执行 `create_all`；它不是迁移工具。
- FastAPI 不是本包依赖；只有使用 FastAPI 示例时才额外安装 `fastapi`。

## Quick start

```python
# file: quickstart.py
from use_mysql import Field, Model, MysqlStore


class User(Model, table=True):
    __tablename__ = "skill_users"  # pyright: ignore[reportAssignmentType]
    id: int | None = Field(default=None, primary_key=True)
    name: str
    mobile: str


store = MysqlStore(
    uri="sqlite+pysqlite:///:memory:",
    generate_schemas=True,
)
store.init()

alice = store.create(User, name="Alice", mobile="mobile-alice")
got = store.get(User, id=alice.id)
carol = store.create(User, name="Carol", mobile="mobile-batch")
batch = store.create_many(
    User,
    [
        {"name": "Bob", "mobile": "mobile-batch"},
        User(name="Dan", mobile="mobile-batch"),
    ],
)
rows = store.filter(User, mobile="mobile-batch")
updated = store.update(alice, name="Alicia")
store.delete(carol)

print("created:", alice.id, "got:", got.name)
print("batch:", len(batch), "filtered:", len(rows))
print("updated:", updated.name)
print("deleted:", store.get(User, id=carol.id) is None)

store.shutdown()
```

预期输出：

```text
created: 1 got: Alice
batch: 2 filtered: 3
updated: Alicia
deleted: True
```

上面的 SQLite 内存库只用于离线验证模型、SQL 执行和 store 行为；生产连接使用 `mysql+pymysql://user:<url-encoded-password>@host:3306/database?charset=utf8mb4`。

## Decorator

本包没有装饰器 API，也不会自动注入 `MysqlStore`。等价的 model/store access pattern 是在应用代码里显式定义一个生命周期装饰器或 context manager；不要把 `@mysql_store`、`@mysql_model` 当作本包导出。

```python
# file: store_decorator.py
from functools import wraps

from use_mysql import Field, Model, MysqlStore


class User(Model, table=True):
    __tablename__ = "decorator_users"  # pyright: ignore[reportAssignmentType]
    id: int | None = Field(default=None, primary_key=True)
    name: str
    mobile: str


def with_store(uri: str):
    def decorator(function):
        @wraps(function)
        def wrapper(*args, **kwargs):
            with MysqlStore(uri=uri, generate_schemas=True) as store:
                store.init()
                return function(store, *args, **kwargs)

        return wrapper

    return decorator


@with_store("sqlite+pysqlite:///:memory:")
def create_and_read(store: MysqlStore) -> str:
    user = store.create(User, name="Alice", mobile="alice")
    return store.get(User, id=user.id).name


print(create_and_read())
```

预期输出：`Alice`。

这个模式每次调用都会创建并 dispose 一个 engine，适合脚本、CLI 或测试边界。长驻应用不要在请求内这样做；应在启动时创建一个 store，并在 FastAPI lifespan 或应用关闭钩子里 `shutdown()`。

## FastAPI

`use-mysql` 没有专门的 FastAPI 集成对象。FastAPI 只负责应用生命周期；`MysqlStore` 在 lifespan 中初始化，路由通过模块级 store 或 `request.app.state.store` 访问。

```python
# file: fastapi_app.py
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException

from use_mysql import Field, Model, MysqlStore


class User(Model, table=True):
    __tablename__ = "fastapi_users"  # pyright: ignore[reportAssignmentType]
    id: int | None = Field(default=None, primary_key=True)
    name: str
    mobile: str


store = MysqlStore(
    uri="sqlite+pysqlite:///:memory:",
    generate_schemas=True,
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    store.init()
    app.state.store = store
    yield
    store.shutdown()


app = FastAPI(lifespan=lifespan)


@app.post("/users/{mobile}")
def create_user(mobile: str, name: str):
    return store.create(User, name=name, mobile=mobile)


@app.get("/users/{mobile}")
def read_user(mobile: str):
    user = store.get(User, mobile=mobile)
    if user is None:
        raise HTTPException(status_code=404, detail="user not found")
    return user


if __name__ == "__main__":
    store.init()
    created = create_user("alice", "Alice")
    read = read_user("alice")
    print(created.name, read.name, read.id == created.id)
    store.shutdown()
```

预期输出：`Alice Alice True`。

边界：

- 本包不注册 FastAPI 依赖、不改响应模型、不提供 DI helper；路由返回 SQLModel 对象时，序列化行为由 FastAPI/Pydantic 决定。
- 同步路由在线程池中执行；不要从 async 路由直接调用可能阻塞的同步 MySQL 操作，除非明确接受事件循环被阻塞。
- 生产应用在 lifespan 中创建一个 store；不要每个请求创建 `MysqlStore`，否则会反复创建/释放连接池。

## Backend choices

本包没有 backend 抽象；唯一的选择是传给 SQLAlchemy 的 URL 和 engine kwargs。

| 场景 | 选择 | 说明 |
| --- | --- | --- |
| 生产 MySQL | `mysql+pymysql://user:<url-encoded-password>@host:3306/database?charset=utf8mb4` | PyMySQL 是当前直接依赖；建议显式设置 `charset=utf8mb4`。 |
| 离线测试 | `sqlite+pysqlite:///:memory:` 或临时 SQLite 文件 | 可验证模型构造、`create_all`、CRUD 和事务；不验证 MySQL 方言行为、锁、权限和真实服务器版本。 |
| 连接保活/断连恢复 | `MysqlStore(uri=..., pool_pre_ping=True, pool_recycle=3600)` | 这些是 SQLAlchemy engine kwargs；包没有自己的重连策略。 |
| 常规 MySQL 连接池 | `MysqlStore(uri=..., pool_size=5, max_overflow=10, pool_timeout=30)` | 参数直接传给 `create_engine`；不要对 SQLite 内存连接照抄这组 QueuePool 参数。 |
| 复杂查询 | `with store.session() as session` | 继续使用 `select(...).where(...).order_by(...).limit(...)`、join、聚合或 raw SQL。 |

```python
# file: engine_choices.py
from use_mysql import Field, Model, MysqlStore


class Item(Model, table=True):
    __tablename__ = "engine_items"  # pyright: ignore[reportAssignmentType]
    id: int | None = Field(default=None, primary_key=True)
    name: str


mysql_uri = "mysql+pymysql://user:<url-encoded-password>@localhost:3306/skill?charset=utf8mb4"
mysql_store = MysqlStore(
    uri=mysql_uri,
    echo=False,
    pool_pre_ping=True,
    pool_recycle=3600,
    pool_size=5,
    max_overflow=10,
    pool_timeout=30,
)
mysql_store.init()

with mysql_store.session() as session:
    assert session.bind.dialect.name == "mysql"
    assert session.bind.dialect.driver == "pymysql"

mysql_store.shutdown()

offline_store = MysqlStore(
    uri="sqlite+pysqlite:///:memory:",
    generate_schemas=True,
)
offline_store.init()
created = offline_store.create(Item, name="first")
assert created.id == 1
offline_store.shutdown()
```

构造 MySQL engine 本身不会连接服务器；第一次执行语句、`generate_schemas=True` 或 pool pre-ping 时才会发生真实 I/O。

`store.session()` 暴露原生 SQLModel `Session`。事务必须显式 `commit()`；出现错误时显式 `rollback()`，不要把 context manager 的退出当作 commit。

```python
# file: session_choices.py
from sqlalchemy import text
from sqlmodel import select

from use_mysql import Field, Model, MysqlStore


class Task(Model, table=True):
    __tablename__ = "session_tasks"  # pyright: ignore[reportAssignmentType]
    id: int | None = Field(default=None, primary_key=True)
    title: str
    done: bool = False


store = MysqlStore(uri="sqlite+pysqlite:///:memory:", generate_schemas=True)
store.init()

with store.session() as session:
    session.add(Task(title="first"))
    session.commit()

with store.session() as session:
    statement = (
        select(Task)
        .where(Task.done == False)  # noqa: E712
        .order_by(Task.id)
        .limit(1)
    )
    task = session.exec(statement).first()
    raw_count = session.exec(
        text("select count(*) from session_tasks where done = :done"),
        params={"done": False},
    ).one()[0]

print(task.title, raw_count)

with store.session() as session:
    session.add(Task(title="not committed"))
    # 没有 commit；Session.__exit__ 只调用 close()，退出后不会出现这一行。

assert store.filter(Task, title="not committed") == []
store.shutdown()
```

预期输出：`first 1`。

## Configuration matrix

| 位置 | 参数 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `MysqlStore(...)` | `uri` | 必填 | 传给 `create_engine` 的 SQLAlchemy URL；生产建议 `mysql+pymysql://...`。 |
| 同上 | `echo` | `False` | 转传给 `create_engine`；开启后输出 SQL 日志。 |
| 同上 | `generate_schemas` | `False` | `init()` 时执行 `SQLModel.metadata.create_all(engine)`。 |
| 同上 | `**kwargs` | 无 | 原样转传给 `create_engine`，例如 `pool_pre_ping`、`pool_recycle`、`pool_size`。 |
| `init()` | 无参数 | — | 创建 engine；`generate_schemas=True` 时建表并设置 `_initialized=True`。 |
| `shutdown()` | 无参数 | — | engine 存在则 `dispose()`，并把 `_initialized=False`。 |
| `session()` | 无参数 | — | engine 不存在时先懒调用 `init()`，返回新 SQLModel `Session`。 |
| `create(model, **kwargs)` | `model`, 字段 | — | 构造模型、`add`、`commit`、`refresh` 并返回实例。 |
| `create_many(model, items)` | model, dict 或 model iterable | — | 同一个 Session 里 `add_all` 后一次性 `commit`，再逐个 `refresh`。 |
| `get(model, **kwargs)` | model, 字段 | — | 只有唯一参数 `id` 时走 `session.get(model, id)`；否则等值 where 并返回 `first()`。 |
| `filter(model, **kwargs)` | model, 字段 | — | 所有 kwargs 组成等值条件，返回完整 `list`。 |
| `update(instance, **kwargs)` | instance, 字段 | — | `setattr`、`add`、`commit`、`refresh` 并返回同一实例；不接受主键 dict。 |
| `delete(instance)` | instance | — | `session.delete` 后 `commit`；方法没有返回值。 |
| 别名 | `useMysql`, `Model`, `Field` | — | 分别是 `MysqlStore`、`SQLModel`、`sqlmodel.Field` 的导出别名。 |

`MysqlStore` 支持 context manager。`with store:` 退出时调用 `shutdown()`，并吞掉 shutdown 自身的异常；业务异常不会被吞掉。

## Common pitfalls

1. **构造不等于连接**：`MysqlStore(uri=...)` 不创建 engine，也不连接；`init()`、`session()` 或 `generate_schemas=True` 才可能触发真实 I/O。
2. **`with store.session()` 不是自动 commit**：SQLModel/SQLAlchemy `Session.__exit__` 在当前版本只调用 `close()`。helper 方法内部显式 commit；手写 Session 也必须自己 commit。
3. **`get(User, id=1)` 有快速路径**：只有当 kwargs 恰好只有 `id` 时才使用 `session.get`；`get(User, id=1, name="Alice")` 会改走等值查询并返回 `first()`。
4. **helper 查询能力很窄**：`get/filter` 只做字段等值，没有 OR、比较、排序、分页、join、聚合或去重；这些要用 `Session` 和 `select()`。
5. **`update` 接收实例**：不能传 model 和 id 让包帮你查找；先 `get`，再 `store.update(instance, field=value)`。
6. **`create_many` 是一次 commit**：它先构造全部对象、`add_all`，再一次 `commit`，然后逐个 `refresh`；不是逐行自动拆分事务。
7. **`generate_schemas=True` 不只建当前类**：它调用全局 `SQLModel.metadata.create_all`，会创建已导入并注册到 metadata 的所有表。
8. **没有迁移**：`create_all` 不修改已有列类型、不删除旧列、不生成 migration history。生产 schema 演进需要 Alembic 或等价流程。
9. **没有 async**：`MysqlStore` 和返回的 `Session` 是同步 API；不要把它当作 async MySQL driver。
10. **pool 参数属于 SQLAlchemy**：`pool_size`、`max_overflow`、`pool_timeout` 只适用于对应池实现；SQLite 内存连接通常不能照抄这组 MySQL 池参数。
11. **URL 里的凭据要转义**：密码中的 `@`、`/`、`:` 等字符需要 URL 编码；日志和错误中可能出现 engine URL 时注意凭据脱敏。
12. **`__exit__` 不改业务结果**：context manager 退出时执行 `shutdown()` 并吞掉它的异常；但函数体抛出的异常仍会继续向外抛。
13. **版本边界比包名重要**：PyPI 0.0.5 没有 `create_many`；如果示例报 `AttributeError`，确认安装的是当前 main，而不是旧发布 wheel。

## Validation

仓库自身基线需要真实 MySQL：

```bash
# shell：在仓库根目录执行
uv sync --group test
uv run pytest -q
```

默认 URI 是 `mysql+pymysql://root:root@localhost:3306/onestep`；可用环境变量 `MYSQL_URI` 覆盖。本机没有 MySQL 时，5 个测试都在 fixture 建连阶段报 `Connection refused`，本次验证基线为 `5 errors`；CI 使用 MySQL 8.0 服务并覆盖 Python 3.11/3.12。

隔离环境安装当前源码并检查公开 API：

```bash
# shell：不要复用仓库 .venv
uv venv /tmp/use-mysql-skill-venv --python 3.11
uv pip install --python /tmp/use-mysql-skill-venv/bin/python .
/tmp/use-mysql-skill-venv/bin/python check_public_api.py
```

```python
# file: check_public_api.py
from importlib.metadata import version

import sqlmodel
from sqlmodel import Field as SqlModelField
from sqlmodel import SQLModel

import use_mysql
from use_mysql import Field, Model, MysqlStore, useMysql


required = ["MysqlStore", "useMysql", "Model", "Field"]
missing = [name for name in required if not hasattr(use_mysql, name)]
assert not missing, f"missing: {missing}"
assert useMysql is MysqlStore
assert Model is SQLModel
assert Field is SqlModelField
assert tuple(use_mysql.__all__) == tuple(required)
print("public API OK:", len(required), "names")
print("installed version:", version("use-mysql"))
```

预期输出：

```text
public API OK: 4 names
installed version: 0.0.5
```

离线行为验收（不要假设有真实 MySQL）：

- `MysqlStore` 能用 SQLite 内存库执行模型定义、`create_all`、`create/create_many/get/filter/update/delete`。
- `store.session()` + `select(...)` 能执行排序、limit、等值过滤；`Session.exec(text(...), params=...)` 能执行参数化 raw SQL。
- `create_many` 同时接受 dict 和已有 model 实例，并返回带数据库主键的对象。
- `select(User).where(User.mobile == "probe")` 能编译为 MySQL 方言和 PyMySQL 的 `%s` 参数占位，并生成参数 mapping；`str` 字段在未设置 `max_length` 时默认编译为 `VARCHAR(255)`。
- 缺少必填字段的模型构造会被 Pydantic/SQLModel 拒绝。
- 未 commit 的手写 `session.add` 在 context 退出后不会变成数据库行。
- `MysqlStore(uri=mysql_uri, pool_size=..., max_overflow=..., pool_pre_ping=True).init()` 能构造 MySQL engine 和 dialect；在没有服务器时这仍不是连接验证。
- 5 个真实 MySQL 仓库测试未执行；本文件中的输出均来自 SQLite 离线替身，MySQL 锁、字符集协商、权限、驱动版本和服务器 SQL 行为需要在真实 MySQL/CI 验收。

## Version & compatibility

- **当前 main 基准**：`0.0.5`（`pyproject.toml`），commit `e73a081`；`Requires-Python >=3.11`；classifiers 覆盖 3.11/3.12；CI 覆盖 3.11/3.12。
- **PyPI 0.0.5 元数据**：wheel/sdist 的 `Requires-Python >=3.8`，与当前 main 的 `>=3.11` 不一致。
- **PyPI 0.0.5 功能差异**：对比 tag `0.0.5`，当前 main 新增 `MysqlStore.create_many`。本文件展示的是当前 main；直接安装 PyPI 0.0.5 时该方法不存在。
- **运行时依赖**：当前 main 与 PyPI 0.0.5 都是 `pymysql>=1.1.2`、`sqlmodel>=0.0.29`；当前本地验证使用 sqlmodel 0.0.29、SQLAlchemy 2.0.45、PyMySQL 1.1.2。
- **Python 边界**：旧发布 wheel 声称 3.8 可用，但当前 main 已明确抬到 3.11。新代码应按 `>=3.11` 验收；不要依赖 PyPI 元数据里的旧 Python 下限。
- **版本约束建议**：安装当前 main 时按 commit 固定；等待包含 `create_many` 和新 Python 下限的新版本发布后，再建议精确的 PyPI range。
- **打包边界**：wheel 只包含 `use_mysql/` 包；`skills/use-mysql/SKILL.md` 是仓库文档，不会进入 wheel。
