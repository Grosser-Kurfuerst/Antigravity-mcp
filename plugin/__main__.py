"""以 python3 -I -B <插件目录> <cli|hook|sidecar> 启动的入口。"""

import sys
import time


def main() -> int:
    args = sys.argv[1:]
    if args == ["hook"]:
        started_ns = time.monotonic_ns()
        from hook import notify

        notify(started_ns)
        return 0
    if args[:1] == ["cli"]:
        from cli import main as cli_main

        return cli_main(args[1:])
    if args == ["sidecar"]:
        from sidecar import main as sidecar_main

        return sidecar_main()
    sys.stderr.write("usage: python3 -I -B <plugin-dir> <cli|hook|sidecar>\n")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
