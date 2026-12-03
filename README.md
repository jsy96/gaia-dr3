# Gaia DR3 恒星目录数据处理工具

从 Gaia DR3 数据库下载恒星数据并进行处理、抽稀、历元转换的 Python 工具集。

## 更新记录

- **2026-12-03**（v1.0.261203-5）
  - **代码整理**：`python/` 只保留现行工具。
    - 弃用历元转换脚本移至 `../python_bak/` 留档：`gaia_g14_toJ2000.py`、`gaia_j2016toJ2000.py`、
      `gaia_j2016.py`；`gaia_toJ2000.py` 与 `getAllWise-gemini.py`（python_bak 已有 md5 相同副本）直接删除。
    - 删除一次性杂项 `t1.py` / `t2.py`（指向旧路径 `D:\star_2024-1017` 的一次性检查/填 0 脚本）。
    - `历元问题.txt`（历元方法研究笔记）移至 `../testdata/`；目录快照 `python.7z` 移至 `../python_bak/`。
    - `gaia_uniform_downsample.py` 原误列在"历元转换"表，实为通用降采样工具，挪回数据处理表。
- **2026-12-03**（v1.0.261203-4）
  - **流程变更：不再做历元转换，历元保持 Gaia DR3 原始 J2016.0**；J2000 归算产物已全部删除。
  - 新增 `gaia_fill0_mag_thin.py`：fill0 → 星等筛选 → 剔密近星对（双方删）→ 校验
    （列序/NaN/坐标范围/星等/复扫残留对=0）→ 输出 csv（供 cat2bin 转 bin，**不加 --j2000**）。
    参数：`星等上限 密近对阈值角秒 输出csv [输入csv]`。
  - 根目录新增一键脚本 `fill0_to_bin.bat`（双击运行）：上述脚本 + `cat2bin.exe` 转 bin，
    参数：`星等上限`、`阈值角秒`、`bin 文件名`，输出 `<名字>.bin`（中间 csv 保留）。
  - `gaia_g14_toJ2000.py` / `gaia_j2016toJ2000.py` / `gaia_toJ2000.py` **已弃用**，仅留档。
- **2026-12-03**（v1.0.261203-3）
  - 用同两脚本产出 `gaia_dr3_9_200.csv`（`gaia_dr3_9.csv` 先归算 J2000 再剔 200"，剩 164,045 颗）。
- **2026-12-03**（v1.0.261203-2）
  - 用 `remove_close_pairs.py` 产出 `gaia_dr3_14_bt36.csv`（36"，剩 12,661,464 颗）。
- **2026-12-03**（v1.0.261203-1）
  - 新增 `gaia_g14_toJ2000.py`：从 `gaia_dr3_fill0.csv` 筛 G≤14 全量（未抽稀），
    完整归算（距离+自行+视向速度）J2016.0 → J2000.0，输出 `gaia_dr3_14.csv`（16,844,156 颗）。
  - 新增 `remove_close_pairs.py`：剔除角距小于阈值的密近星对（**双方都删**），
    cKDTree 全天搜索；支持命令行参数 `输入csv 输出csv 阈值角秒`。
    产出 `gaia_dr3_14_bt18.csv`（18"，剩 15,361,668 颗）与 `gaia_dr3_10_200.csv`
    （`gaia_dr3_10.csv` 先归算 J2000 再剔 200"，剩 403,514 颗）。
  - `gaia_g14_toJ2000.py` 支持命令行参数：`输入csv 输出csv [星等上限]`。

## 项目简介

本项目提供了一系列脚本，用于从 Gaia Data Release 3 (DR3) 下载恒星数据，并将其处理成适合天文应用的格式。主要功能包括：

- 从 Gaia 官方 TAP 服务下载数据
- 使用 HEALPix 进行全天均匀抽稀
- 星等筛选 + 密近星对剔除（历元保持 J2016.0，不做历元转换）
- FITS/CSV 格式互转
- 分块数据合并

## 文件说明

### 数据下载

| 文件 | 功能 |
|------|------|
| `gaia_download.py` | 通过 TAP 服务异步下载 Gaia DR3 数据（G<14），分块保存为 CSV |
| `getGaiadr3g14.py` | 使用 pyvo 下载 G<14 的恒星数据，支持断点续传，保存为 FITS |
| `getAllWise.py` | 下载 WISE 红外天文卫星数据 |
| `getAllWise-gemini.py` | Gemini 版本的 WISE 数据下载 |
| `getHipparcos.py` | 下载 Hipparcos 恒星目录数据 |

### 数据处理

| 文件 | 功能 |
|------|------|
| `gaia_catalog_reduce.py` | 使用 HEALPix 将数据均匀分布到全天像素，优先保留亮星 |
| `merge_gaia_chunks.py` | 将多个 FITS/CSV 分块文件合并成一个文件 |
| `readfits.py` | 将 FITS 文件转换为 CSV，支持批量合并 |
| `fill0.py` | 将 CSV 中的 NaN 缺失值填充为 0 |
| `gaia_fill0_mag_thin.py` | **当前主流程**：fill0 → 星等筛选 → 剔密近星对 → 校验 → 输出 csv（不做历元转换），供 cat2bin 转 bin；参数：`星等上限 阈值角秒 输出csv [输入csv]` |
| `remove_close_pairs.py` | 剔除角距小于阈值的密近星对成员（双方删除），cKDTree 全天搜索，可传参：`输入csv 输出csv 阈值角秒` |
| `gaia_uniform_downsample.py` | 均匀降采样（通用工具，与历元无关） |

### 历元转换（⚠️ 已弃用，脚本已移至 `../python_bak/`）

> 2026-12-03 起流程**不做历元转换**，历元全程保持 Gaia DR3 原始 J2016.0；
> cat2bin 转 bin 时不加 `--j2000`。原历元转换脚本
> （`gaia_g14_toJ2000.py`、`gaia_j2016toJ2000.py`、`gaia_toJ2000.py`、`gaia_j2016.py`）
> 已移至 `../python_bak/` 留档，勿用于生产。

## 数据处理流程

```mermaid
graph LR
    A[下载 Gaia DR3] --> B[合并分块文件]
    B --> C[HEALPix 均匀抽稀]
    C --> D[填充缺失值]
    D --> E[星等筛选 + 剔密近星对 gaia_fill0_mag_thin.py]
    E --> F[cat2bin 转 bin 历元保持 J2016.0]
```

## 依赖环境

本机无系统级 Python，统一用 [uv](https://docs.astral.sh/uv/) 管理。无需预先 `pip install`，`uv run --no-project` 会按需自动拉取并缓存依赖；以下命令均在**项目根目录** `D:\a_star_catalog` 下执行：

```bash
uv run --no-project \
  --with requests --with pandas --with numpy \
  --with astropy --with astropy-healpix --with pyvo --with astroquery \
  python/<脚本>.py
```

主要依赖：`requests pandas numpy astropy astropy-healpix pyvo astroquery`

## 使用示例

### 1. 下载 Gaia DR3 数据

```bash
uv run --no-project --with requests --with pandas python/gaia_download.py
```

### 2. 合并分块文件

```python
from merge_gaia_chunks import merge_chunks

merge_chunks(
    input_dir="D:/a_star_catalog/gaia_dr3_chunks",
    output_file="D:/a_star_catalog/gaia_dr3_merged.csv",
    method='csv',
    deduplicate=True
)
```

### 3. HEALPix 均匀抽稀

```bash
uv run --no-project --with pandas --with numpy --with astropy --with astropy-healpix python/gaia_catalog_reduce.py
```

### 4. 星等筛选 + 剔密近星对（当前主流程，不做历元转换）

```bash
# 星等上限 密近对阈值角秒 输出csv [输入csv，默认 gaia_dr3_fill0.csv]
uv run --no-project --with pandas --with numpy --with scipy \
  python/gaia_fill0_mag_thin.py 14 18 nav14_bt18.csv
```

### 5. 一键转 bin（推荐）

双击根目录 `fill0_to_bin.bat`（按提示输入星等/阈值/bin 名），或命令行：

```bat
fill0_to_bin.bat 14 18 nav14_bt18.bin
```

### 6. 单独剔除密近星对

```bash
# 输入 输出 阈值角秒（去掉角距 < 18" 的星对成员，双方都删）
uv run --no-project --with pandas --with numpy --with scipy \
  python/remove_close_pairs.py 输入.csv 输出.csv 18
```

## 配置参数

### HEALPix 抽稀配置 (gaia_catalog_reduce.py)

- `NSIDE = 128` - 全天划分为 196,608 个像素
- `STARS_PER_PIXEL = 1` - 每个像素保留 1 颗星

### 优先级规则

- 优先级 0: G ≤ 7.0 等且有视差数据
- 优先级 1: G < 10.0 等且有视差数据
- 优先级 2: G < 14.0 等且有视差数据

## 输出数据

处理后的星表包含以下字段：

| 字段 | 说明 |
|------|------|
| `source_id` | Gaia 源 ID |
| `ra` | 赤经 (度) |
| `dec` | 赤纬 (度) |
| `parallax` | 视差 (mas) |
| `pmra` | 赤经自行 (mas/yr) |
| `pmdec` | 赤纬自行 (mas/yr) |
| `radial_velocity` | 径向速度 (km/s) |
| `phot_g_mean_mag` | G 波段平均星等 |

## 许可证

MIT License

## 作者

jsy96
