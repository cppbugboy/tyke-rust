# 在能上网的机器上执行，产出 tyke-rust 的离线 vendor 目录
#
# 用法：
#   ./generate-vendor.sh [输出目录]       # 默认 ./out
#
# 前置：已装 Rust ≥ 1.85（windows-sys 0.101 的 MSRV），且能访问 crates.io。
# 产物：out/tyke-rust-vendor.tar.gz，拷回离线机器解压到 tyke-rust/ 即可。
set -euo pipefail

OUT="${1:-./out}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROBE="$HERE/deps-probe"

echo "== 0/6 环境检查"
cargo --version
rustc --version
RUSTC_VER=$(rustc --version | sed -E 's/^rustc ([0-9]+)\.[0-9]+.*/\1/')
if [ "${RUSTC_VER:-0}" -lt 1 ]; then
    echo "!! 无法识别 rustc 版本"; exit 1
fi
if [ "$RUSTC_VER" -lt 1 ]; then
    echo "!! 需要 rustc >= 1.85"; exit 1
fi
MINOR=$(rustc --version | sed -E 's/^rustc [0-9]+\.([0-9]+).*/\1/')
if [ "$RUSTC_VER" -eq 1 ] && [ "$MINOR" -lt 85 ]; then
    echo "!! 需要 rustc >= 1.85（windows-sys 0.101 的 MSRV），当前 $(rustc --version)"; exit 1
fi

mkdir -p "$OUT"
# 转成绝对路径：后面会 cd 到临时工作目录，相对路径会让产物落到被 trap 删除的目录里。
OUT="$(cd "$OUT" && pwd)"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
cp -r "$PROBE" "$WORK/probe"
cd "$WORK/probe"

echo
echo "== 1/6 固定版本解析（生成 Cargo.lock）"
cargo generate-lockfile
echo "--- 解析结果："
lock_list() {
        awk '/^name = /{n=$3; gsub(/"/,"",n)}
             /^version = /{v=$3; gsub(/"/,"",v); if (n != "") { printf "    %-16s %s\n", n, v; n="" }}' "$1"
    }
lock_list Cargo.lock

echo
echo "== 2/6 vendor 依赖源码"
cargo vendor --locked vendor > vendor-config.txt
echo "--- 已 vendor 的包："
ls vendor | sed 's/^/    /'

echo
echo "== 3/6 校验 vendor 内容（含跨平台依赖）"
# 9 个是真正会用到/会编译的；libc 与 windows-sys 必须同时在，
# 这证明"只在一个平台跑 vendor 也能覆盖另一个平台"。
CRITICAL="libc windows-sys windows-link serde serde_core serde_json itoa memchr zmij"
for want in $CRITICAL; do
    if [ ! -d "vendor/$want" ]; then
        echo "!! 缺少 vendor/$want —— cargo vendor 未覆盖跨目标依赖"
        exit 1
    fi
done
VENDORED=$(find vendor -mindepth 1 -maxdepth 1 -type d | wc -l | tr -d ' ')
echo "--- vendor 包数量: $VENDORED（期望 14 = 9 个实际使用 + 5 个 serde_core 的 cfg(any()) derive 链）"
if [ "$VENDORED" -ne 14 ]; then
    echo "    注意：数量与预期不同，可能上游依赖变了；实际清单："
    ls vendor | sed 's/^/      /'
fi

echo
echo "== 4/6 组装交付目录"
mkdir -p "$OUT/.cargo"
cp -r vendor "$OUT/vendor"
cp Cargo.lock "$OUT/Cargo.lock"
cp "$HERE/deps-probe/Cargo.toml" "$OUT/deps-probe-Cargo.toml"
cp -r "$HERE/deps-probe/src" "$OUT/deps-probe-src"
cat > "$OUT/.cargo/config.toml" <<'EOF'
# 离线构建：依赖全部来自随源码分发的 vendor/ 目录，不访问 crates.io。
[source.crates-io]
replace-with = "vendored-sources"

[source.vendored-sources]
directory = "vendor"

[net]
offline = true
EOF

echo
echo "== 5/6 用全新 CARGO_HOME 做离线验证（证明不依赖任何缓存/网络）"
FRESH_HOME="$(mktemp -d)"
(
    cd "$OUT"
    mkdir -p smoke/src
    cp deps-probe-Cargo.toml smoke/Cargo.toml
    cp -r deps-probe-src/* smoke/src/
    mkdir -p smoke/.cargo
    sed 's#"vendor"#"../vendor"#' .cargo/config.toml > smoke/.cargo/config.toml
    cd smoke
    CARGO_HOME="$FRESH_HOME" cargo build --offline --release
    echo "--- 离线冒烟程序输出："
    CARGO_HOME="$FRESH_HOME" ./target/release/tyke-rust-deps-probe
)
rm -rf "$FRESH_HOME"

echo
echo "== 6/6 打包"
{
    echo "生成时间: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "rustc: $(rustc --version)"
    echo "cargo: $(cargo --version)"
    echo
    echo "== Cargo.lock 包清单 =="
    lock_list "$OUT/Cargo.lock"
    echo
    echo "== vendor/ 大小 =="
    du -sh "$OUT/vendor"
} > "$OUT/VENDOR-MANIFEST.txt"
cat "$OUT/VENDOR-MANIFEST.txt"

cd "$OUT"
tar -czf tyke-rust-vendor.tar.gz vendor .cargo/config.toml Cargo.lock deps-probe-Cargo.toml deps-probe-src VENDOR-MANIFEST.txt
rm -rf "$OUT/smoke"

echo
echo "================ 完成 ================"
echo "产物： $(cd "$OUT" && pwd)/tyke-rust-vendor.tar.gz  ($(du -h "$OUT/tyke-rust-vendor.tar.gz" | cut -f1))"
echo
echo "拷回离线机器后："
echo "  mkdir -p tyke-rust && tar xzf tyke-rust-vendor.tar.gz -C tyke-rust"
echo "  cd tyke-rust && cargo build --offline"
echo
echo "注意：Cargo.lock 必须一起带回去（它锁定了 vendor 里的精确版本）。"
