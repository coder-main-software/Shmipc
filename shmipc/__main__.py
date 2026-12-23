"""python -m shmipc ls | stat NAME | rm NAME"""
import glob
import os
import sys

from . import stat, unlink


def main(argv):
    default = "/dev/shm" if os.path.isdir("/dev/shm") else "/tmp"
    base = os.path.join(os.environ.get("SHMIPC_DIR") or default, "shmipc.")
    if argv[:1] == ["ls"]:
        for p in sorted(glob.glob(glob.escape(base) + "*")):
            try:
                print(p[len(base):], stat(p))
            except (OSError, RuntimeError):
                pass
    elif len(argv) == 2 and argv[0] == "stat":
        print(stat(argv[1]))
    elif len(argv) == 2 and argv[0] == "rm":
        sys.exit(0 if unlink(argv[1]) else 1)
    else:
        sys.exit(__doc__)


main(sys.argv[1:])
