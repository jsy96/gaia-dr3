# -*- coding: utf-8 -*-
"""
从 gaia_dr3_fill0.csv (G<14 全量、未抽稀、NaN 已填 0、历元 J2016.0)
筛选 G <= 14 的恒星，完整归算(距离+自行+视向速度)到 J2000.0，
保存为 gaia_dr3_14.csv。ra/dec 列原地替换为 J2000 值，列顺序不变：
ra, dec, parallax, pmra, pmdec, radial_velocity, phot_g_mean_mag, source_id

用法:
    uv run --no-project --with pandas --with numpy --with astropy \
        python/gaia_g14_toJ2000.py [输入csv 输出csv [星等上限]]
不带参数时使用下方默认值。
"""
import sys
import time
import numpy as np
import pandas as pd
import astropy.units as u
from astropy.coordinates import SkyCoord, Distance
from astropy.time import Time

INPUT_PATH = r'D:\a_star_catalog\gaia_dr3_fill0.csv'
OUTPUT_PATH = r'D:\a_star_catalog\gaia_dr3_14.csv'
MAG_LIMIT = 14.0
CHUNK_SIZE = 1_000_000

SRC_EPOCH = Time(2016.0, format='jyear')   # Gaia DR3 参考历元 J2016.0
TGT_EPOCH = Time(2000.0, format='jyear')   # 目标历元 J2000.0


def propagate_chunk(df):
    # 缺失值兜底填 0 (fill0.csv 已填过，这里防御性再补一次)
    df = df.fillna(0)

    # 非正视差(<=0)用极小正值代替，避免距离计算出错
    plx = df['parallax'].values.astype(float).copy()
    plx[plx <= 0] = 0.01

    coords = SkyCoord(
        ra=df['ra'].values * u.deg,
        dec=df['dec'].values * u.deg,
        distance=Distance(parallax=plx * u.mas),
        pm_ra_cosdec=df['pmra'].values * u.mas / u.yr,
        pm_dec=df['pmdec'].values * u.mas / u.yr,
        radial_velocity=df['radial_velocity'].values * u.km / u.s,
        frame='icrs',
        obstime=SRC_EPOCH,
    )
    coords_j2000 = coords.apply_space_motion(new_obstime=TGT_EPOCH)

    df['ra'] = coords_j2000.ra.deg
    df['dec'] = coords_j2000.dec.deg
    return df


def main():
    input_path = INPUT_PATH
    output_path = OUTPUT_PATH
    mag_limit = MAG_LIMIT
    if len(sys.argv) >= 3:
        input_path, output_path = sys.argv[1], sys.argv[2]
    if len(sys.argv) >= 4:
        mag_limit = float(sys.argv[3])

    t0 = time.time()
    total_in = 0
    total_out = 0
    header = True
    for chunk in pd.read_csv(input_path, chunksize=CHUNK_SIZE):
        total_in += len(chunk)
        sub = chunk[chunk['phot_g_mean_mag'] <= mag_limit]
        if len(sub) > 0:
            sub = propagate_chunk(sub)
            sub.to_csv(output_path, mode='w' if header else 'a',
                       index=False, header=header)
            header = False
            total_out += len(sub)
        print(f"[{time.strftime('%H:%M:%S')}] 已读 {total_in} 行, "
              f"累计输出 {total_out} 颗, 用时 {time.time() - t0:.0f}s", flush=True)

    print(f"完成: 输入 {total_in} 行, G<={mag_limit} 保留 {total_out} 颗")
    print(f"已保存: {output_path}")


if __name__ == '__main__':
    main()
