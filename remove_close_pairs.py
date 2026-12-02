# -*- coding: utf-8 -*-
"""
去掉星对角距小于阈值(默认 18 角秒)的所有星：
任一恒星只要存在一颗邻星与其角距小于阈值，双方一律删除
(并集删除，用于星敏感器剔除双星/密近星对)。
用笛卡尔单位矢量 + cKD树 全天搜索近距星对，16M 量级星表可跑。

用法:
    uv run --no-project --with pandas --with numpy --with scipy \
        python/remove_close_pairs.py [输入csv 输出csv 阈值角秒]
不带参数时使用下方默认值。
"""
import sys
import time
import numpy as np
import pandas as pd
from scipy.spatial import cKDTree

INPUT_PATH = r'D:\a_star_catalog\gaia_dr3_14.csv'
OUTPUT_PATH = r'D:\a_star_catalog\gaia_dr3_14_bt18.csv'
MIN_SEP_ARCSEC = 18.0


def main():
    input_path = INPUT_PATH
    output_path = OUTPUT_PATH
    min_sep = MIN_SEP_ARCSEC
    if len(sys.argv) == 4:
        input_path, output_path, min_sep = sys.argv[1], sys.argv[2], float(sys.argv[3])

    t0 = time.time()
    print("读取星表...", flush=True)
    df = pd.read_csv(input_path)
    print(f"共 {len(df)} 颗, 用时 {time.time() - t0:.0f}s", flush=True)

    ra = np.deg2rad(df['ra'].values)
    dec = np.deg2rad(df['dec'].values)
    # 天球单位矢量 (笛卡尔)
    xyz = np.column_stack((
        np.cos(dec) * np.cos(ra),
        np.cos(dec) * np.sin(ra),
        np.sin(dec),
    ))

    print("构建 KD 树...", flush=True)
    tree = cKDTree(xyz)

    # 角距 theta 对应弦长 2*sin(theta/2)
    chord = 2.0 * np.sin(np.deg2rad(min_sep / 3600.0) / 2.0)
    print("搜索近距星对...", flush=True)
    pairs = tree.query_pairs(r=chord, output_type='ndarray')
    print(f"角距 < {min_sep}\" 的星对: {len(pairs)} 对, "
          f"用时 {time.time() - t0:.0f}s", flush=True)

    if len(pairs):
        bad = np.unique(pairs.ravel())
    else:
        bad = np.array([], dtype=np.int64)
    print(f"需删除恒星: {len(bad)} 颗", flush=True)

    keep = np.ones(len(df), dtype=bool)
    keep[bad] = False
    df_out = df[keep]
    df_out.to_csv(output_path, index=False)
    print(f"完成: 原始 {len(df)} 颗, 删除 {len(bad)} 颗, 剩余 {len(df_out)} 颗")
    print(f"已保存: {output_path}")
    print(f"总耗时 {time.time() - t0:.0f}s", flush=True)


if __name__ == '__main__':
    main()
