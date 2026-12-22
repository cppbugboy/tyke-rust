﻿﻿﻿# 在能上网的 Windows 机器上执行，产出 tyke-rust 的离线 vendor 目录
#
# 用法（PowerShell）：
#   .\generate-vendor.ps1 -Out .\out
#
# 前置：已装 Rust >= 1.85（windows-sys 0.101 的 MSRV），且能访问 crates.io。
# 产物：out\tyke-rust-vendor.tar.gz，拷回离线机器后解压到 tyke-rust\ 即可。
param(
    [string]$Out = ".\out"
)

$ErrorActionPreference = "Stop"

# 以 "name/version" 成对打印 Cargo.lock 里的包，用于核对解析结果。
function Show-Lock([string]$Path) {
    $n = $null
    foreach ($line in Get-Content $Path) {
        if ($line -match '^name = "(.+)"$') { $n = $Matches[1] }
        elseif ($line -match '^version = "(.+)"$' -and $n) {
            "    {0,-16} {1}" -f $n, $Matches[1]
            $n = $null
        }
    }
}
$Here = Split-Path -Parent $MyInvocation.MyCommand.Path
$Probe = Join-Path $Here "deps-probe"

Write-Host "== 0/6 环境检查" -ForegroundColor Cyan
cargo --version
rustc --version
$verLine = (rustc --version)                      # rustc 1.100.1 (xxx 2026-11-25)
if ($verLine -notmatch '^rustc (\d+)\.(\d+)\.') { throw "无法识别 rustc 版本" }
$major = [int]$Matches[1]; $minor = [int]$Matches[2]
if ($major -lt 1 -or ($major -eq 1 -and $minor -lt 85)) {
    throw "需要 rustc >= 1.85（windows-sys 0.101 的 MSRV），当前 $verLine"
}

# 输出目录必须在 Push-Location 之前解析成绝对路径：之后会在临时目录里工作。
$OutAbs = [System.IO.Path]::GetFullPath((Join-Path (Get-Location).Path $Out))
New-Item -ItemType Directory -Force -Path $OutAbs | Out-Null
$Work = Join-Path ([System.IO.Path]::GetTempPath()) ("tyke-vendor-" + [guid]::NewGuid().ToString("N"))
Copy-Item -Recurse $Probe $Work
Push-Location $Work
try {
    Write-Host "`n== 1/6 固定版本解析（生成 Cargo.lock）" -ForegroundColor Cyan
    cargo generate-lockfile
    Write-Host "--- 解析结果："
    Show-Lock (Join-Path (Get-Location).Path "Cargo.lock")

    Write-Host "`n== 2/6 vendor 依赖源码" -ForegroundColor Cyan
    cargo vendor --locked vendor | Tee-Object -FilePath vendor-config.txt
    Write-Host "--- 已 vendor 的包："
    Get-ChildItem vendor -Directory | ForEach-Object { "    " + $_.Name }

    Write-Host "`n== 3/6 校验 vendor 内容（含跨平台依赖）" -ForegroundColor Cyan
    # 9 个真正会用到的；libc 与 windows-sys 必须同时在 —— 这证明只在一个平台跑
    # vendor 也能覆盖另一个平台（Cargo 解析时不评估 cfg）。
    foreach ($want in @("libc","windows-sys","windows-link","serde","serde_core","serde_json","itoa","memchr","zmij")) {
        if (-not (Test-Path (Join-Path "vendor" $want))) {
            throw "缺少 vendor\$want —— cargo vendor 未覆盖跨目标依赖"
        }
    }
    $vendored = (Get-ChildItem vendor -Directory).Count
    Write-Host "--- vendor 包数量: $vendored（期望 14 = 9 个实际使用 + 5 个 serde_core 的 cfg(any()) derive 链）"
    if ($vendored -ne 14) {
        Write-Host "    注意：数量与预期不同，可能上游依赖变了；实际清单："
        Get-ChildItem vendor -Directory | ForEach-Object { "      " + $_.Name }
    }

    Write-Host "`n== 4/6 组装交付目录" -ForegroundColor Cyan
    New-Item -ItemType Directory -Force -Path (Join-Path $OutAbs ".cargo") | Out-Null
    Copy-Item -Recurse vendor (Join-Path $OutAbs "vendor")
    Copy-Item Cargo.lock (Join-Path $OutAbs "Cargo.lock")
    Copy-Item (Join-Path $Probe "Cargo.toml") (Join-Path $OutAbs "deps-probe-Cargo.toml")
    Copy-Item -Recurse (Join-Path $Probe "src") (Join-Path $OutAbs "deps-probe-src")

    @"
# 离线构建：依赖全部来自随源码分发的 vendor/ 目录，不访问 crates.io。
[source.crates-io]
replace-with = "vendored-sources"

[source.vendored-sources]
directory = "vendor"

[net]
offline = true
"@ | Set-Content -Encoding utf8 (Join-Path $OutAbs ".cargo\config.toml")

    Write-Host "`n== 5/6 用全新 CARGO_HOME 做离线验证（证明不依赖缓存/网络）" -ForegroundColor Cyan
    $FreshHome = Join-Path ([System.IO.Path]::GetTempPath()) ("tyke-cargo-" + [guid]::NewGuid().ToString("N"))
    New-Item -ItemType Directory -Force -Path $FreshHome | Out-Null
    $Smoke = Join-Path $OutAbs "smoke"
    New-Item -ItemType Directory -Force -Path (Join-Path $Smoke "src"), (Join-Path $Smoke ".cargo") | Out-Null
    Copy-Item (Join-Path $OutAbs "deps-probe-Cargo.toml") (Join-Path $Smoke "Cargo.toml")
    Copy-Item -Recurse (Join-Path $OutAbs "deps-probe-src\*") (Join-Path $Smoke "src")
    (Get-Content (Join-Path $OutAbs ".cargo\config.toml")) -replace 'directory = "vendor"', 'directory = "../vendor"' |
        Set-Content -Encoding utf8 (Join-Path $Smoke ".cargo\config.toml")
    Push-Location $Smoke
    try {
        $env:CARGO_HOME = $FreshHome
        cargo build --offline --release
        Write-Host "--- 离线冒烟程序输出："
        & ".\target\release\tyke-rust-deps-probe.exe"
    } finally { Pop-Location; Remove-Item -Recurse -Force $FreshHome }
    Remove-Item -Recurse -Force $Smoke

    Write-Host "`n== 6/6 打包" -ForegroundColor Cyan
    $manifest = Join-Path $OutAbs "VENDOR-MANIFEST.txt"
    @(
        "生成时间: $(Get-Date -Format o)"
        "rustc: $(rustc --version)"
        "cargo: $(cargo --version)"
        ""
        "== Cargo.lock 包清单 =="
        (Show-Lock (Join-Path $OutAbs "Cargo.lock"))
    ) | Set-Content -Encoding utf8 $manifest
    Get-Content $manifest

    $tar = Join-Path $OutAbs "tyke-rust-vendor.tar.gz"
    tar -czf $tar -C $OutAbs vendor .cargo/config.toml Cargo.lock deps-probe-Cargo.toml deps-probe-src VENDOR-MANIFEST.txt

    Write-Host "`n================ 完成 ================" -ForegroundColor Green
    Write-Host "产物： $tar"
    Write-Host "拷回离线机器后的用法见 README.md"
} finally {
    Pop-Location
    Remove-Item -Recurse -Force $Work -ErrorAction SilentlyContinue
}
