#!/usr/bin/env python3
"""Build the Cython MinHash kernel in-place.

Compiles `blockx/_encoder/_native_minhash.pyx` into a platform/ABI-specific shared object that
lands directly in `blockx/_encoder/` (the source package dir). Run this on the devbox against the
worker's linux python3.12 venv so the ABI tag matches: `python build_native.py`. Then just rsync
`blockx/` -> the venv `site-packages/blockx/` to install it. Does not touch the pyproject build
backend; this is only the ephemeral native extension used by the `measure/cython-encode` branch.
"""
import os
from setuptools import Distribution, Extension
from setuptools.command.build_ext import build_ext

from Cython.Build import cythonize

ROOT = os.path.dirname(os.path.abspath(__file__))

def main() -> None:
    os.chdir(ROOT)
    ext = Extension(
        "blockx._encoder._native_minhash",
        [os.path.join("blockx", "_encoder", "_native_minhash.pyx")],
        include_dirs=[os.path.join("blockx", "_encoder")],
        extra_compile_args=["-O2"],
    )
    dist = Distribution({"ext_modules": cythonize([ext], language_level=3)})
    cmd = build_ext(dist)
    cmd.inplace = 1
    cmd.build_lib = "."
    cmd.build_temp = os.path.join(ROOT, "build_native_tmp")
    cmd.ensure_finalized()
    cmd.run()

if __name__ == "__main__":
    main()