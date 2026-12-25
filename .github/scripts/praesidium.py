"""Revisor の静的解析 (Praesidium) を、この場の clang で回す。

使い方: python praesidium.py <依存の置き場> [<比べる元の commit>]

置き場には、Lorica・Portus・Lapilli・Revisor の写しを lorica・portus・lapilli・revisor の名前で置いておく。
見るリポの中に置くと、依存のヘッダもこのリポのコードとして数えられるので、外に置く。
MSVC の標準ライブラリで解析すると、Linux では出ない指摘が出る。そのため Windows で回す。
"""

import hashlib
import json
import os
import pathlib
import shutil
import subprocess
import sys
import tarfile
import urllib.request
import zipfile

JSON_URL = "https://github.com/nlohmann/json/releases/download/v3.11.3/json.tar.xz"
JSON_SHA256 = "d6c65aca6b1ed68e7a182f4757257b107ae403032760ed6ef121c9d55e81757d"
BOOST_URL = "https://github.com/boostorg/boost/releases/download/boost-1.87.0/boost-1.87.0-b2-nodocs.zip"
BOOST_SHA256 = "40efbb1f38b8cf186fd7bb12809f561ae1c233bae0f75146862e9bfce77d0d42"
OPENSSL_INCLUDE = "C:/Program Files/OpenSSL/include"
# 審査をする PC は、GitHub の Windows の約 3 倍かかり、clang の 1 回が 120 秒を超えると打ち切られて不合格になる。
# それより手前で気付けるように、ここでは 1 回の長さを抑える。超えたら、そのファイルを分ける
LONGEST_SECONDS = 30
VSWHERE = "C:/Program Files (x86)/Microsoft Visual Studio/Installer/vswhere.exe"


def fetch(url: str, sha256: str, to: pathlib.Path) -> pathlib.Path:
    with urllib.request.urlopen(url, timeout=120) as reply, open(to, "wb") as out:
        shutil.copyfileobj(reply, out)
    if hashlib.sha256(to.read_bytes()).hexdigest() != sha256:
        raise SystemExit(f"中身が違う: {url}")
    return to


# 検査の道具には手を入れずに、clang の 1 回ごとの長さを控える
TIMER = """
import childProcess from "node:child_process";
import { appendFileSync } from "node:fs";
import { syncBuiltinESMExports } from "node:module";
const execFile = childProcess.execFile;
childProcess.execFile = (command, args, options, done) => {
  const from = performance.now();
  return execFile(command, args, options, (...result) => {
    const pass = args.includes("--analyze") ? "analyze" : args.includes("-E") ? "expand" : "compile";
    const seconds = (performance.now() - from) / 1000;
    appendFileSync(process.env.PRAESIDIUM_TIMES, JSON.stringify({ pass, seconds, args }) + "\\n");
    done(...result);
  });
};
syncBuiltinESMExports();
"""


def slowest(times: pathlib.Path) -> list[tuple[float, str, str]]:
    """長くかかった順。ファイルは、引数のうちソースの名前で終わる物。"""
    rows = []
    for line in times.read_text(encoding="utf-8").splitlines():
        row = json.loads(line)
        sources = [arg for arg in row["args"] if arg.endswith((".cpp", ".hpp", ".h"))]
        rows.append((row["seconds"], row["pass"], sources[-1] if sources else "?"))
    return sorted(rows, reverse=True)


def head_of(repository: pathlib.Path) -> str:
    return subprocess.run(["git", "rev-parse", "HEAD"], cwd=repository, check=True, capture_output=True,
                          text=True).stdout.strip()[:12]


def visual_studio_clang() -> str:
    found = subprocess.run([VSWHERE, "-latest", "-property", "installationPath"], check=True, capture_output=True,
                           text=True).stdout.strip()
    return str(pathlib.Path(found, "VC/Tools/Llvm/x64/bin/clang++.exe"))


def prepare(host: pathlib.Path) -> pathlib.Path:
    """解析が使う包みの場所を書く。包みの名前は、写しの commit から作る。"""
    with tarfile.open(fetch(JSON_URL, JSON_SHA256, host / "json.tar.xz")) as archive:
        archive.extractall(host, filter="data")
    with zipfile.ZipFile(fetch(BOOST_URL, BOOST_SHA256, host / "boost.zip")) as archive:
        archive.extractall(host, [name for name in archive.namelist() if name.startswith("boost-1.87.0/boost/")])
    # Revisor が使う唯一の部品は、自分のサブモジュールの中にある
    shutil.copytree(host / "revisor/lib/lapilli/packages/one-shot", host / "revisor/node_modules/@ludiars/one-shot")
    includes = {
        "lr-" + head_of(host / "lorica"): host / "lorica/include",
        "pt-" + head_of(host / "portus"): host / "portus/cpp/include",
        "lp-" + head_of(host / "lapilli"): host / "lapilli/native/include",
        "odeum-openssl-3": pathlib.Path(OPENSSL_INCLUDE),
        "odeum-json-3-11-3": host / "json/include",
        "odeum-boost-1-87-0": host / "boost-1.87.0",
    }
    settings = {
        "version": 1,
        "compilers": {"cpp": visual_studio_clang()},
        "includePackages": {name: str(path) for name, path in includes.items()},
    }
    (host / "praesidium.host.json").write_text(json.dumps(settings), encoding="utf-8")
    config = host / "revisor.config.json"
    config.write_text("{}", encoding="utf-8")
    return config


def main() -> int:
    host = pathlib.Path(sys.argv[1]).resolve()
    config = prepare(host)
    timer = host / "timer.mjs"
    timer.write_text(TIMER, encoding="utf-8")
    times = host / "times.jsonl"
    times.write_text("", encoding="utf-8")
    command = ["node", "--import", timer.as_uri(), str(host / "revisor/src/praesidium/cli.mjs"), "--repo", "."]
    if len(sys.argv) > 2 and sys.argv[2]:
        command += ["--base", sys.argv[2]]
    environment = {**os.environ, "REVISOR_CONFIG_PATH": str(config), "PRAESIDIUM_TIMES": str(times)}
    done = subprocess.run(command, env=environment, stdout=subprocess.PIPE, encoding="utf-8")
    result = json.loads(done.stdout)
    bad = [check for check in result["checks"] if check["status"] != "passed"]
    print(f"{result['status']}: {len(result['checks'])} 件のうち {len(bad)} 件に指摘、決まりの違反 {len(result['findings'])} 件")
    print("解析していないファイル:", result.get("coverage", {}).get("nativeNotAnalyzed", []))
    for item in [result.get("reason"), *result["findings"], *bad]:
        if item:
            print(json.dumps(item, ensure_ascii=False, indent=1) if isinstance(item, dict) else item)
    rows = slowest(times)
    print(f"clang を {len(rows)} 回。長い順 (上限 {LONGEST_SECONDS} 秒):")
    for seconds, kind, file in rows[:15]:
        print(f"  {seconds:6.1f} 秒  {kind:7}  {file}")
    if not rows or rows[0][0] > LONGEST_SECONDS:
        print("長すぎるファイルがあるか、長さを測れていない")
        return done.returncode or 1
    return done.returncode


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    sys.exit(main())
