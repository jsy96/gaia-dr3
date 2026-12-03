# -*- coding: utf-8 -*-
"""
fill0 星表 → 按星等筛选 + 剔除密近星对 → 校验 → 输出 csv（供 cat2bin.exe 转 bin）。

【重要】历元保持 Gaia DR3 原始 J2016.0，本脚本不做任何历元转换。
cat2bin.exe 对本脚本输出的 csv 转换时【不要加 --j2000】（默认口径即 J2016.0）。

流程:
    1. 分块读取 fill0 星表（NaN 已填 0，此处再防御性补一次）
    2. 筛选 phot_g_mean_mag <= 星等上限
    3. 剔除角距小于阈值的密近星对（双方一律删除，cKDTree 全天搜索）
    4. 校验：列序不变、无 NaN、ra/dec 范围合法、星等上限生效、复扫残留星对 = 0
    5. 写出 csv（列顺序与 fill0 完全一致）

用法:
    uv run --no-project --with pandas --with numpy --with scipy \
        python/gaia_fill0_mag_thin.py <星等上限> <密近对阈值角秒> <输出csv> [输入csv]
退出码: 0=成功, 2=参数错误, 3=校验失败
"""
import sys
import time
import numpy as np
import pandas as pd
from scipy.spatial import cKDTree

INPUT_PATH = r'D:\a_star_catalog\gaia_dr3_fill0.csv'
CHUNK_SIZE = 1_000_000

# cat2bin.exe 要求的列顺序（与 fill0 一致，不可变动）
COLS = ['ra', 'dec', 'parallax', 'pmra', 'pmdec',
        'radial_velocity', 'phot_g_mean_mag', 'source_id']


def chord_of(arcsec):
    """角距对应的单位球弦长 2*sin(theta/2)"""
    return 2.0 * np.sin(np.deg2rad(arcsec / 3600.0) / 2.0)


def unit_xyz(ra_deg, dec_deg):
    ra = np.deg2rad(ra_deg)
    dec = np.deg2rad(dec_deg)
    return np.column_stack((
        np.cos(dec) * np.cos(ra),
        np.cos(dec) * np.sin(ra),
        np.sin(dec),
    ))


def find_close_pairs(ra_deg, dec_deg, min_sep_arcsec):
    """返回角距 < 阈值 的星对数组 (i, j)"""
    tree = cKDTree(unit_xyz(ra_deg, dec_deg))
    return tree.query_pairs(r=chord_of(min_sep_arcsec), output_type='ndarray')


def main():
    if len(sys.argv) < 4:
        print(__doc__)
        print(f"[错误] 参数不足。示例: python/gaia_fill0_mag_thin.py 14 18 nav14_bt18.csv")
        sys.exit(2)

    try:
        mag_limit = float(sys.argv[1])
        min_sep = float(sys.argv[2])
    except ValueError:
        print(f"[错误] 星等/阈值必须是数字，收到: {sys.argv[1]!r} {sys.argv[2]!r}")
        sys.exit(2)
    if not (0.0 < mag_limit <= 25.0):
        print(f"[错误] 星等上限应在 (0, 25] 内，收到 {mag_limit}")
        sys.exit(2)
    if not (0.0 <= min_sep < 3600.0):
        print(f"[错误] 密近对阈值应在 [0, 3600) 角秒内，收到 {min_sep}")
        sys.exit(2)

    output_path = sys.argv[3]
    input_path = sys.argv[4] if len(sys.argv) >= 5 else INPUT_PATH
    if output_path == input_path:
        print(f"[错误] 输出路径与输入相同，拒绝覆盖: {output_path}")
        sys.exit(2)

    t0 = time.time()
    def elapsed():
        return f"[{time.strftime('%H:%M:%S')}] 用时 {time.time() - t0:.0f}s"

    print(f"输入: {input_path}")
    print(f"星等上限: G <= {mag_limit}, 密近对阈值: {min_sep}\" (双方删除)")
    print(f"历元: J2016.0 (Gaia DR3 原始, 不做历元转换)")
    print(f"输出: {output_path}")

    # 1+2. 分块读取并按星等筛选
    parts = []
    total_in = 0
    for chunk in pd.read_csv(input_path, chunksize=CHUNK_SIZE):
        total_in += len(chunk)
        sub = chunk[chunk['phot_g_mean_mag'] <= mag_limit]
        if len(sub) > 0:
            parts.append(sub)
        print(f"{elapsed()} 已读 {total_in} 行", flush=True)

    if not parts:
        print(f"[错误] 没有星等 <= {mag_limit} 的恒星，输出为空，中止。")
        sys.exit(3)

    df = pd.concat(parts, ignore_index=True)
    del parts
    df = df.fillna(0)                      # 防御性补 0（fill0 已填过）
    df = df[COLS]                          # 强制列顺序
    n_filtered = len(df)
    print(f"{elapsed()} 筛选后 G<={mag_limit}: {n_filtered} 颗", flush=True)

    # 3. 剔除密近星对（双方删除）
    if min_sep > 0:
        pairs = find_close_pairs(df['ra'].values, df['dec'].values, min_sep)
        if len(pairs):
            bad = np.unique(pairs.ravel())
        else:
            bad = np.array([], dtype=np.int64)
        print(f"{elapsed()} 角距 < {min_sep}\" 的星对: {len(pairs)} 对, "
              f"删除 {len(bad)} 颗", flush=True)
        keep = np.ones(n_filtered, dtype=bool)
        keep[bad] = False
        df = df[keep]
    else:
        print("阈值为 0, 跳过密近星对剔除")
    n_out = len(df)

    # 4. 校验
    print(f"{elapsed()} 开始校验...", flush=True)
    errors = []

    if list(df.columns) != COLS:
        errors.append(f"列顺序不符: {list(df.columns)}")

    if df.isna().any().any():
        errors.append("存在 NaN 残留")

    ra, dec, mag = df['ra'].values, df['dec'].values, df['phot_g_mean_mag'].values
    if ra.min() < 0.0 or ra.max() >= 360.0:
        errors.append(f"ra 越界: [{ra.min()}, {ra.max()}]")
    if dec.min() < -90.0 or dec.max() > 90.0:
        errors.append(f"dec 越界: [{dec.min()}, {dec.max()}]")
    if mag.max() > mag_limit:
        errors.append(f"星等超限: max = {mag.max()} > {mag_limit}")

    if min_sep > 0:
        residual = find_close_pairs(ra, dec, min_sep)
        print(f"{elapsed()} 复扫残留星对 (< {min_sep}\"): {len(residual)} 对", flush=True)
        if len(residual) > 0:
            errors.append(f"残留密近星对 {len(residual)} 对 ≠ 0")

    if errors:
        print("[校验失败]")
        for e in errors:
            print(f"  - {e}")
        sys.exit(3)
    print(f"{elapsed()} 校验通过: 列序/NaN/坐标范围/星等/密近对 全部 OK", flush=True)

    # 5. 写出
    df.to_csv(output_path, index=False)
    print(f"完成: 输入 {total_in} 行, G<={mag_limit} 筛得 {n_filtered} 颗, "
          f"剔除后输出 {n_out} 颗")
    print(f"已保存: {output_path}")
    print(f"总耗时 {time.time() - t0:.0f}s")
    print(f"下一步: cat2bin.exe \"{output_path}\" (不加 --j2000)")


if __name__ == '__main__':
    main()
