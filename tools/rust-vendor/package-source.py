#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""把 tyke-rust 整个源码树打成可离线构建的源码包（含隐藏目录与锁文件）。

打包内容（缺一不可）：
  - 全部 crates/、docs/、tools/、Cargo.toml、rustfmt.toml、README.md、LICENSE；
  - 隐藏目录 `.cargo/config.toml`（把 crates-io 重定向到 vendor/ 并强制离线）；
  - `Cargo.lock`（锁定 vendor 里的精确版本）；
  - `vendor/`（14 个 vendored crate，含 .cargo-checksum.json）。

打包前先做完整性校验：Cargo.lock 里的每个 registry 包都必须在 vendor/ 中，
`vendor/<pkg>/.cargo-checksum.json` 的 package 校验和必须与 Cargo.lock 一致，
且 files 里列出的每个文件 sha256 必须与磁盘内容一致。

用法：
  python package-source.py [--source <tyke-rust 目录>] [--out <tar.gz>] [--prefix tyke-rust]

设计为跨平台（Windows / Linux），只用标准库；生成 POSIX tar.gz。
"""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import re
import sys
import tarfile
import time

DEFAULT_PREFIX = "tyke-rust"
# 不入包的目录/文件（相对源码根，使用 / 分隔）。
EXCLUDE_DIRS = {"target", "tools/rust-vendor/out", ".git", "__pycache__"}
EXCLUDE_SUFFIXES = (".tar.gz", ".pyc")


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def parse_lock_registry_packages(lock_path: str) -> dict[str, dict]:
    """解析 Cargo.lock（v3/v4）的 [[package]]，返回 registry 包名 -> {version, checksum}。"""
    text = open(lock_path, encoding="utf-8").read()
    packages: dict[str, dict] = {}
    for block in re.split(r"^\[\[package\]\]\s*$", text, flags=re.M)[1:]:
        fields = dict(re.findall(r'^(\w+)\s*=\s*"([^"]*)"', block, flags=re.M))
        name = fields.get("name")
        source = fields.get("source", "")
        if not name or not source.startswith("registry+"):
            continue
        packages[name] = {
            "version": fields.get("version", ""),
            "checksum": fields.get("checksum", ""),
        }
    return packages


def verify_vendor(root: str) -> tuple[int, list[str]]:
    """校验 vendor/ 与 Cargo.lock 一致；返回 (包数, 错误列表)。"""
    errors: list[str] = []
    lock_path = os.path.join(root, "Cargo.lock")
    vendor_dir = os.path.join(root, "vendor")
    config_path = os.path.join(root, ".cargo", "config.toml")

    for required in (lock_path, vendor_dir, config_path):
        if not os.path.exists(required):
            errors.append(f"缺少必需文件/目录：{os.path.relpath(required, root)}")
    if errors:
        return 0, errors

    config = open(config_path, encoding="utf-8").read()
    if "replace-with" not in config or "vendored-sources" not in config or 'directory = "vendor"' not in config:
        errors.append(".cargo/config.toml 未把 crates-io 指向 vendor/")
    if "offline = true" not in config:
        errors.append(".cargo/config.toml 未设置 [net] offline = true")

    lock_pkgs = parse_lock_registry_packages(lock_path)
    vendor_names = sorted(
        d for d in os.listdir(vendor_dir)
        if os.path.isdir(os.path.join(vendor_dir, d))
    )
    if sorted(lock_pkgs) != vendor_names:
        missing = sorted(set(lock_pkgs) - set(vendor_names))
        extra = sorted(set(vendor_names) - set(lock_pkgs))
        if missing:
            errors.append(f"vendor/ 缺少 Cargo.lock 中的包：{missing}")
        if extra:
            errors.append(f"vendor/ 多出 Cargo.lock 之外的包：{extra}")

    files_checked = 0
    for name in vendor_names:
        pkg_dir = os.path.join(vendor_dir, name)
        ck_path = os.path.join(pkg_dir, ".cargo-checksum.json")
        if not os.path.isfile(ck_path):
            errors.append(f"vendor/{name} 缺少 .cargo-checksum.json")
            continue
        try:
            ck = json.load(open(ck_path, encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            errors.append(f"vendor/{name}/.cargo-checksum.json 不可读：{exc}")
            continue
        if name in lock_pkgs and ck.get("package") != lock_pkgs[name]["checksum"]:
            errors.append(f"vendor/{name} 的 package 校验和与 Cargo.lock 不一致")
        for rel, expected in sorted(ck.get("files", {}).items()):
            path = os.path.join(pkg_dir, rel)
            if not os.path.isfile(path):
                errors.append(f"vendor/{name}/{rel} 缺失（checksum 清单里有）")
                continue
            actual = sha256_file(path)
            files_checked += 1
            if actual != expected:
                errors.append(f"vendor/{name}/{rel} sha256 不匹配")
    # 额外文件检测：vendor 里存在但 checksum 清单没列的文件说明目录被改动过。
    for name in vendor_names:
        ck = json.load(open(os.path.join(vendor_dir, name, ".cargo-checksum.json"), encoding="utf-8"))
        listed = set(ck.get("files", {}).keys())
        pkg_dir = os.path.join(vendor_dir, name)
        for dirpath, _dirnames, filenames in os.walk(pkg_dir):
            for fn in filenames:
                rel = os.path.relpath(os.path.join(dirpath, fn), pkg_dir).replace(os.sep, "/")
                if rel == ".cargo-checksum.json":
                    continue
                if rel not in listed:
                    errors.append(f"vendor/{name}/{rel} 不在 checksum 清单里（多余/被改动）")
    return len(vendor_names), errors


def iter_package_files(root: str):
    """产出 (绝对路径, 归档内相对路径) 列表，含隐藏文件，排除构建产物。"""
    for dirpath, dirnames, filenames in os.walk(root):
        rel_dir = os.path.relpath(dirpath, root).replace(os.sep, "/")
        if rel_dir == ".":
            rel_dir = ""
        kept = []
        for d in sorted(dirnames):
            rel = f"{rel_dir}/{d}" if rel_dir else d
            if rel in EXCLUDE_DIRS or d in (".git", "__pycache__"):
                continue
            kept.append(d)
        dirnames[:] = kept
        for fn in sorted(filenames):
            if fn.endswith(EXCLUDE_SUFFIXES):
                continue
            full = os.path.join(dirpath, fn)
            rel = f"{rel_dir}/{fn}" if rel_dir else fn
            yield full, rel


def main() -> int:
    here = os.path.dirname(os.path.abspath(__file__))
    default_src = os.path.dirname(os.path.dirname(here))  # tyke-rust/
    parser = argparse.ArgumentParser(description="打包 tyke-rust 离线源码包")
    parser.add_argument("--source", default=default_src, help="tyke-rust 源码根目录")
    parser.add_argument("--out", default="", help="输出 tar.gz 路径")
    parser.add_argument("--prefix", default=DEFAULT_PREFIX, help="归档内顶层目录名")
    args = parser.parse_args()

    root = os.path.abspath(args.source)
    if not os.path.isfile(os.path.join(root, "Cargo.toml")):
        print(f"!! 找不到 workspace：{root}/Cargo.toml", file=sys.stderr)
        return 1

    print(f"== 校验 vendor 完整性：{root}")
    count, errors = verify_vendor(root)
    if errors:
        print(f"!! vendor 校验失败（{len(errors)} 项）：", file=sys.stderr)
        for e in errors[:50]:
            print(f"   - {e}", file=sys.stderr)
        return 1
    print(f"   vendor 包数量：{count}，checksum 与 Cargo.lock 一致")

    out = args.out
    if not out:
        out = os.path.join(
            os.path.dirname(root),
            f"{args.prefix}-source-{time.strftime('%Y%m%d-%H%M%S')}.tar.gz",
        )
    out = os.path.abspath(out)
    os.makedirs(os.path.dirname(out), exist_ok=True)

    files = list(iter_package_files(root))
    rels = {rel for _full, rel in files}
    for must in (".cargo/config.toml", "Cargo.lock", "Cargo.toml", "LICENSE", "vendor"):
        present = must in rels or any(r.startswith(must + "/") for r in rels)
        if not present:
            print(f"!! 源码包缺少必需项：{must}", file=sys.stderr)
            return 1

    total_bytes = 0
    with tarfile.open(out, "w:gz", format=tarfile.PAX_FORMAT) as tar:
        for full, rel in files:
            st = os.stat(full)
            # 只保留可读权限位；mtime 固定为源文件 mtime，不写 uid/gid 名称。
            info = tarfile.TarInfo(name=f"{args.prefix}/{rel}")
            info.size = st.st_size
            info.mtime = int(st.st_mtime)
            info.mode = 0o755 if (st.st_mode & 0o111) else 0o644
            info.uid = info.gid = 0
            info.uname = info.gname = ""
            with open(full, "rb") as f:
                tar.addfile(info, f)
            total_bytes += st.st_size

    digest = sha256_file(out)
    print(f"== 源码包：{out}")
    print(f"   文件数：{len(files)}，原始大小：{total_bytes} 字节，sha256：{digest}")
    print("   已包含：.cargo/config.toml / Cargo.lock / vendor/ / LICENSE")
    return 0


if __name__ == "__main__":
    sys.exit(main())
