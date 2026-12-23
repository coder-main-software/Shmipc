import os
import sys
from setuptools import Extension, setup

args = ["-std=c++17", "-O3"]
if os.environ.get("SHMIPC_PORTABLE"):
    args.append("-DSHMIPC_PORTABLE")
if sys.platform == "darwin":
    args.append("-mmacosx-version-min=10.14")

setup(name="shmipc", version="2.0.0", packages=["shmipc"], python_requires=">=3.8",
      ext_modules=[Extension("shmipc._core", ["src/py.cpp"], depends=["include/shmipc.hpp"],
                             extra_compile_args=args, language="c++")])
