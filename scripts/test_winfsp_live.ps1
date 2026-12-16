# Tier-2 Live Windows 11 + WinFsp Real-Kernel Verification Suite
# Exercises Hollow end-to-end through a real WinFsp drive letter (default H:) on Windows:
#   W1: Real WinFsp mount + POSIX/NTFS file ops (small, multi-chunk >1 MiB, nested dirs, rename, truncate, delete)
#   W2: Multi-threaded concurrent file read/write stress directly on H:\
#   W3: Real Windows zero-copy 'hollow offload' (NTFS Junction mklink /J -> H:\offloads\...) + flush + evict + cloud read through Junction
#   W4: Real Windows 'hollow restore' (Junction -> real local NTFS directory, SHA-256 bit-exact)
#   W5: Fast atomic 'hollow rm -r' + 'hollow gc --dead-only --permanent' + 0 staging leak check
#   W6: Unmount + Cold Remount H:\ with empty cache dir -> 100% SHA-256 bit-exact cloud verification
#   W7: Real WinFsp directory mountpoint (C:\...\HollowMnt instead of drive letter) + cloud readback
#   W8: Live Dual-Device Multi-Mount WinFsp CRDT Sync (H: + I: concurrent edits, conflict unlink resolution, Option A dir merge)
#   W9: Native Windows NTFS Local-Directory Bidirectional Sync (sync-dir) + One-Way Backup & Snapshot Restore (zero WinFsp!)
param(
    [string]$Drive = "H:",
    [string]$HollowBin = ""
)

$ErrorActionPreference = "Stop"

$RootDir = Split-Path -Parent $PSScriptRoot
if ([string]::IsNullOrEmpty($HollowBin)) {
    $HollowBin = Join-Path $RootDir "bin\hollow.exe"
}

$Work = Join-Path $env:TEMP "hwinfsp-$PID"
$DataDir = Join-Path $Work "data"
$CloudDir = Join-Path $Work "cloud"
$CacheHot = Join-Path $Work "cache_hot"
$CacheCold = Join-Path $Work "cache_cold"
$LogFile = Join-Path $Work "daemon.log"
$ErrLogFile = Join-Path $Work "daemon.err.log"
$script:DaemonProc = $null

function Get-BytesSha256([byte[]]$Bytes) {
    $sha = [System.Security.Cryptography.SHA256]::Create()
    try {
        $hash = $sha.ComputeHash($Bytes)
        return ([BitConverter]::ToString($hash) -replace '-', '').ToLowerInvariant()
    } finally {
        $sha.Dispose()
    }
}

function Get-FileSha256([string]$Path) {
    return (Get-FileHash -Algorithm SHA256 -Path $Path).Hash.ToLowerInvariant()
}

$script:CurrentMount = ""

function Get-MountProbe([string]$Target) {
    if ($Target -match '^[A-Za-z]:$') { return "$Target\" }
    return $Target
}

function Stop-HollowMount {
    if ($null -ne $script:DaemonProc) {
        if (-not $script:DaemonProc.HasExited) {
            try {
                Stop-Process -Id $script:DaemonProc.Id -Force -ErrorAction SilentlyContinue
                $script:DaemonProc.WaitForExit(5000) | Out-Null
            } catch {}
        }
        $script:DaemonProc = $null
    }
    if (-not [string]::IsNullOrEmpty($script:CurrentMount)) {
        $probe = Get-MountProbe $script:CurrentMount
        for ($i = 0; $i -lt 40; $i++) {
            if (-not (Test-Path $probe)) { break }
            Start-Sleep -Milliseconds 150
        }
        $script:CurrentMount = ""
    }
}

function Start-HollowMount([string]$CacheDir, [string]$Label, [string]$MountTarget = $Drive) {
    New-Item -ItemType Directory -Force -Path $CacheDir | Out-Null
    $script:CurrentMount = $MountTarget
    $probe = Get-MountProbe $MountTarget
    $args = @(
        "mount",
        "--data-dir", $DataDir,
        "--cache-dir", $CacheDir,
        "--mode", "fuse",
        "--volname", "HollowWinTest",
        "--cache-max-mb", "4",
        "--ram-cache-mb", "2",
        "--staging-max-mb", "8",
        "--min-free-mb", "0",
        "--pack-size-mb", "1",
        "--chunk-size-mb", "1",
        "--quiescence", "1s",
        "--tiny-quiescence", "1s",
        "--auto-gc", "0s",
        "--auto-snapshot=false",
        $MountTarget
    )
    $script:DaemonProc = Start-Process -FilePath $HollowBin -ArgumentList $args -RedirectStandardOutput $LogFile -RedirectStandardError $ErrLogFile -PassThru -WindowStyle Hidden

    $sockPath = Join-Path $DataDir "hollow.sock"
    $ready = $false
    for ($i = 0; $i -lt 100; $i++) {
        if ($script:DaemonProc.HasExited) {
            Write-Error "hollow.exe exited early during $Label mount ($MountTarget):`n$(Get-Content $LogFile -Raw -ErrorAction SilentlyContinue)`n$(Get-Content $ErrLogFile -Raw -ErrorAction SilentlyContinue)"
        }
        if ((Test-Path $sockPath) -and (Test-Path $probe)) {
            $ready = $true
            break
        }
        Start-Sleep -Milliseconds 150
    }
    if (-not $ready) {
        Write-Error "Timed out waiting for WinFsp mount $MountTarget ($Label):`n$(Get-Content $LogFile -Raw -ErrorAction SilentlyContinue)`n$(Get-Content $ErrLogFile -Raw -ErrorAction SilentlyContinue)"
    }
    Write-Host "[OK] WinFsp mounted ($Label) at $MountTarget (pid=$($script:DaemonProc.Id))"
}

function Invoke-HollowCli([string[]]$CliArgs) {
    $out = & $HollowBin @CliArgs 2>&1
    if ($LASTEXITCODE -ne 0) {
        throw "hollow $($CliArgs -join ' ') failed (exit $LASTEXITCODE): $out"
    }
    return ($out -join "`n")
}

try {
    if (Test-Path "$Drive\") {
        throw "Drive $Drive is already in use; pass -Drive X: with an unused letter"
    }
    if (-not (Test-Path $HollowBin)) {
        Write-Host "[BUILD] Building $HollowBin (CGO_ENABLED=0)..."
        Push-Location $RootDir
        try {
            $env:CGO_ENABLED = "0"
            go build -o $HollowBin .\cmd\hollow
            if ($LASTEXITCODE -ne 0) { throw "go build failed" }
        } finally { Pop-Location }
    }

    New-Item -ItemType Directory -Force -Path $DataDir, $CloudDir | Out-Null
    Invoke-HollowCli @("init", "--data-dir", $DataDir, "--backend", "localdir", "--local-dir", $CloudDir) | Out-Null

    Start-HollowMount $CacheHot "warm"

    $manifest = @{}
    $rng = [System.Random]::new(20261216)

    # --- W1: Real WinFsp NTFS/POSIX ops ---
    New-Item -ItemType Directory -Force -Path "$Drive\w1\sub" | Out-Null
    $smallBytes = [System.Text.Encoding]::UTF8.GetBytes(("hollow-winfsp-hello-" * 300))
    $largeBytes = New-Object byte[] (1500 * 1024 + 137) # >1 MiB multi-chunk
    $rng.NextBytes($largeBytes)

    [System.IO.File]::WriteAllBytes("$Drive\w1\small.bin", $smallBytes)
    [System.IO.File]::WriteAllBytes("$Drive\w1\sub\large.bin", $largeBytes)
    Rename-Item -Path "$Drive\w1\small.bin" -NewName "small_renamed.bin"
    if (Test-Path "$Drive\w1\small.bin") { throw "W1 old path still exists after rename!" }
    if ((Get-FileSha256 "$Drive\w1\small_renamed.bin") -ne (Get-BytesSha256 $smallBytes)) { throw "W1 small readback mismatch!" }
    if ((Get-FileSha256 "$Drive\w1\sub\large.bin") -ne (Get-BytesSha256 $largeBytes)) { throw "W1 large readback mismatch!" }

    # Truncate shrink check
    $truncPath = "$Drive\w1\trunc.bin"
    $tBytes = New-Object byte[] 65536
    $rng.NextBytes($tBytes)
    [System.IO.File]::WriteAllBytes($truncPath, $tBytes)
    $fs = [System.IO.File]::Open($truncPath, [System.IO.FileMode]::Open, [System.IO.FileAccess]::ReadWrite)
    $fs.SetLength(12345)
    $fs.Close()
    if ((Get-Item $truncPath).Length -ne 12345) { throw "W1 truncate shrink length mismatch!" }
    # Overwrite-rename (atomic temp -> existing target swap used by VS Code / Git / SQLite)
    $owOrig = [System.Text.Encoding]::UTF8.GetBytes("v1-original-content")
    $owNew  = [System.Text.Encoding]::UTF8.GetBytes("v2-atomic-overwritten-payload-123456")
    [System.IO.File]::WriteAllBytes("$Drive\w1\atomic.txt", $owOrig)
    [System.IO.File]::WriteAllBytes("$Drive\w1\atomic.txt.tmp", $owNew)
    Move-Item -Force -Path "$Drive\w1\atomic.txt.tmp" -Destination "$Drive\w1\atomic.txt"
    if (Test-Path "$Drive\w1\atomic.txt.tmp") { throw "W1 overwrite-rename left temp file behind!" }
    if ((Get-FileSha256 "$Drive\w1\atomic.txt") -ne (Get-BytesSha256 $owNew)) { throw "W1 overwrite-rename content mismatch!" }

    $manifest["w1\small_renamed.bin"] = Get-BytesSha256 $smallBytes
    $manifest["w1\sub\large.bin"] = Get-BytesSha256 $largeBytes
    $manifest["w1\trunc.bin"] = Get-BytesSha256 $tBytes[0..12344]
    $manifest["w1\atomic.txt"] = Get-BytesSha256 $owNew
    Write-Host "[W1 PASS] Real WinFsp create, multi-chunk (>1 MiB), rename, overwrite-rename, truncate verified"

    # --- W2: Multi-threaded concurrent file read/write stress directly on H:\ ---
    New-Item -ItemType Directory -Force -Path "$Drive\w2_parallel" | Out-Null
    $jobs = @()
    for ($t = 0; $t -lt 6; $t++) {
        $jobs += Start-Job -ScriptBlock {
            param($drv, $tid)
            $r = [System.Random]::new(5000 + $tid)
            $out = @{}
            for ($k = 0; $k -lt 12; $k++) {
                $rel = "w2_parallel\t${tid}_f${k}.bin"
                $p = "$drv\$rel"
                $len = $r.Next(4096, 49152)
                $buf = New-Object byte[] $len
                $r.NextBytes($buf)
                [System.IO.File]::WriteAllBytes($p, $buf)
                $got = [System.IO.File]::ReadAllBytes($p)
                if ($got.Length -ne $buf.Length) { throw "len mismatch on $rel" }
                $sha = [System.Security.Cryptography.SHA256]::Create()
                $h1 = ([BitConverter]::ToString($sha.ComputeHash($buf)) -replace '-', '').ToLowerInvariant()
                $h2 = ([BitConverter]::ToString($sha.ComputeHash($got)) -replace '-', '').ToLowerInvariant()
                $sha.Dispose()
                if ($h1 -ne $h2) { throw "hash mismatch on $rel" }
                $out[$rel] = $h1
            }
            return $out
        } -ArgumentList $Drive, $t
    }
    $results = $jobs | Wait-Job | Receive-Job
    $jobs | Remove-Job
    foreach ($res in $results) {
        foreach ($k in $res.Keys) { $manifest[$k] = $res[$k] }
    }
    Write-Host "[W2 PASS] 6-way parallel WinFsp read/write stress (72 files) 100% bit-exact"

    # --- W3: Real Windows zero-copy 'hollow offload' with spaces, read-only .git/objects, and dropped build cache ---
    $offSrc = Join-Path $Work "My Win Project (2026)"
    New-Item -ItemType Directory -Force -Path (Join-Path $offSrc "assets") | Out-Null
    New-Item -ItemType Directory -Force -Path (Join-Path $offSrc ".git\objects\aa") | Out-Null
    New-Item -ItemType Directory -Force -Path (Join-Path $offSrc "target\debug") | Out-Null
    $offA = New-Object byte[] (32 * 1024)
    $offB = New-Object byte[] (1200 * 1024)
    $gitObj = New-Object byte[] (8 * 1024)
    $rng.NextBytes($offA)
    $rng.NextBytes($offB)
    $rng.NextBytes($gitObj)
    [System.IO.File]::WriteAllBytes((Join-Path $offSrc "readme.bin"), $offA)
    [System.IO.File]::WriteAllBytes((Join-Path $offSrc "assets\big.bin"), $offB)
    $gitObjPath = Join-Path $offSrc ".git\objects\aa\deadbeef"
    [System.IO.File]::WriteAllBytes($gitObjPath, $gitObj)
    (Get-Item $gitObjPath).IsReadOnly = $true
    # Also place a read-only artifact under a .hollowignore-dropped directory
    [System.IO.File]::WriteAllText((Join-Path $offSrc ".hollowignore"), "target/`n")
    $dropArt = Join-Path $offSrc "target\debug\readonly_build.o"
    [System.IO.File]::WriteAllBytes($dropArt, $offA)
    (Get-Item $dropArt).IsReadOnly = $true

    $shaA = Get-BytesSha256 $offA
    $shaB = Get-BytesSha256 $offB
    $shaGit = Get-BytesSha256 $gitObj

    Invoke-HollowCli @("cloud", "offload", "--data-dir", $DataDir, "--policy", "drop-caches", "--json", $offSrc) | Out-Null
    $offItem = Get-Item $offSrc -Force
    if (-not ($offItem.Attributes -band [System.IO.FileAttributes]::ReparsePoint)) {
        throw "W3 expected $offSrc to become an NTFS Junction ReparsePoint, got $($offItem.Attributes)"
    }
    if (Test-Path (Join-Path $offSrc "target")) {
        throw "W3 expected .hollowignore target/ to be dropped!"
    }
    # Flush + Evict("/") so reads through the NTFS Junction MUST come from cloud packs,
    # AND verify read-only .git/objects staging file was cleanly removed (0 staging leaks)!
    Invoke-HollowCli @("cloud", "flush", "--data-dir", $DataDir) | Out-Null
    Invoke-HollowCli @("cloud", "evict", "--data-dir", $DataDir, "/") | Out-Null
    $w3Leaks = Get-ChildItem -Path (Join-Path $DataDir "staging") -Recurse -File -ErrorAction SilentlyContinue | Where-Object { $_.Length -gt 0 }
    if ($w3Leaks) { throw "W3 read-only .git/objects or drop-caches leaked staging files: $($w3Leaks.FullName -join ', ')" }

    if ((Get-FileSha256 (Join-Path $offSrc "readme.bin")) -ne $shaA) { throw "W3 cloud read through NTFS Junction (readme.bin) mismatch!" }
    if ((Get-FileSha256 (Join-Path $offSrc "assets\big.bin")) -ne $shaB) { throw "W3 cloud read through NTFS Junction (big.bin) mismatch!" }
    if ((Get-FileSha256 (Join-Path $offSrc ".git\objects\aa\deadbeef")) -ne $shaGit) { throw "W3 cloud read through NTFS Junction (.git/objects) mismatch!" }

    # CoW write THROUGH the NTFS Junction on an evicted cloud file -> flush -> evict -> verify cloud persistence!
    $offAEdited = New-Object byte[] (40 * 1024)
    $rng.NextBytes($offAEdited)
    [System.IO.File]::WriteAllBytes((Join-Path $offSrc "readme.bin"), $offAEdited)
    $shaA = Get-BytesSha256 $offAEdited
    Invoke-HollowCli @("cloud", "flush", "--data-dir", $DataDir) | Out-Null
    Invoke-HollowCli @("cloud", "evict", "--data-dir", $DataDir, "/") | Out-Null
    if ((Get-FileSha256 (Join-Path $offSrc "readme.bin")) -ne $shaA) { throw "W3 CoW edit through NTFS Junction mismatch after evict!" }
    Write-Host "[W3 PASS] Windows zero-copy offload (spaces + read-only .git/objects + drop-caches + NTFS Junction CoW edit) verified with 0 staging leaks"

    # --- W4: Real Windows 'hollow cloud restore' (Junction -> real local NTFS directory) ---
    Invoke-HollowCli @("cloud", "restore", "--data-dir", $DataDir, $offSrc) | Out-Null
    $restItem = Get-Item $offSrc -Force
    if ($restItem.Attributes -band [System.IO.FileAttributes]::ReparsePoint) {
        throw "W4 expected $offSrc to be restored as a real NTFS directory, still ReparsePoint!"
    }
    if ((Get-FileSha256 (Join-Path $offSrc "readme.bin")) -ne $shaA) { throw "W4 restored readme.bin mismatch!" }
    if ((Get-FileSha256 (Join-Path $offSrc "assets\big.bin")) -ne $shaB) { throw "W4 restored big.bin mismatch!" }
    if ((Get-FileSha256 (Join-Path $offSrc ".git\objects\aa\deadbeef")) -ne $shaGit) { throw "W4 restored .git/objects mismatch!" }
    Write-Host "[W4 PASS] Windows hollow cloud restore (Junction -> real NTFS dir) 100% SHA-256 bit-exact"

    # --- W5: Fast atomic 'hollow cloud rm -r' + 'hollow gc --dead-only --permanent' + 0 staging leaks ---
    New-Item -ItemType Directory -Force -Path "$Drive\w5_rm\sub" | Out-Null
    for ($i = 0; $i -lt 20; $i++) {
        [System.IO.File]::WriteAllBytes("$Drive\w5_rm\sub\del_$i.bin", $smallBytes)
    }
    Invoke-HollowCli @("cloud", "flush", "--data-dir", $DataDir) | Out-Null
    Invoke-HollowCli @("cloud", "rm", "--data-dir", $DataDir, "-r", "/w5_rm") | Out-Null
    if (Test-Path "$Drive\w5_rm") { throw "W5 /w5_rm still visible after hollow cloud rm -r!" }
    Invoke-HollowCli @("gc", "--data-dir", $DataDir, "--dead-only", "--permanent") | Out-Null
    Invoke-HollowCli @("cloud", "flush", "--data-dir", $DataDir) | Out-Null
    Invoke-HollowCli @("cloud", "evict", "--data-dir", $DataDir, "/") | Out-Null

    $stJson = Invoke-HollowCli @("status", "--data-dir", $DataDir, "--json") | ConvertFrom-Json
    if ($stJson.vault.DirtyFiles -ne 0) { throw "W5 expected 0 DirtyFiles, got $($stJson.vault.DirtyFiles)" }
    $stgLeaks = Get-ChildItem -Path (Join-Path $DataDir "staging") -Recurse -File -ErrorAction SilentlyContinue | Where-Object { $_.Length -gt 0 }
    if ($stgLeaks) { throw "W5 staging leaked files: $($stgLeaks.FullName -join ', ')" }
    Write-Host "[W5 PASS] hollow rm -r + GC + flush + evict: DirtyFiles=0, staging_leaked=0B"

    # --- W6: Unmount + Cold Remount H:\ with empty cache dir -> full SHA-256 verify ---
    Stop-HollowMount
    Start-HollowMount $CacheCold "cold"

    foreach ($rel in ($manifest.Keys | Sort-Object)) {
        $p = "$Drive\$rel"
        $gotSha = Get-FileSha256 $p
        if ($gotSha -ne $manifest[$rel]) {
            throw "W6 COLD REMOUNT CORRUPTION on ${rel}: got=$gotSha want=$($manifest[$rel])"
        }
    }
    Write-Host "[W6 PASS] Cold remount verified $($manifest.Count)/$($manifest.Count) files 100% SHA-256 bit-exact!"

    # --- W7: Real WinFsp directory mountpoint (e.g. C:\...\HollowMnt) ---
    Stop-HollowMount
    $dirMount = Join-Path $Work "HollowDirMount"
    $cacheDirMnt = Join-Path $Work "cache_dirmnt"
    Start-HollowMount $cacheDirMnt "dir-mount" $dirMount
    if ((Get-FileSha256 (Join-Path $dirMount "w1\sub\large.bin")) -ne $manifest["w1\sub\large.bin"]) {
        throw "W7 WinFsp directory mount readback mismatch!"
    }
    if ((Get-FileSha256 (Join-Path $dirMount "w1\atomic.txt")) -ne $manifest["w1\atomic.txt"]) {
        throw "W7 WinFsp directory mount atomic.txt mismatch!"
    }
    Write-Host "[W7 PASS] WinFsp directory mountpoint ($dirMount) cold cloud readback verified!"
    Stop-HollowMount

    # --- W8: Live Dual-Device WinFsp Multi-Mount CRDT Sync (H: + I: sharing one encrypted cloud vault!) ---
    $SyncCloud = Join-Path $Work "sync_cloud"
    $SyncDataA = Join-Path $Work "sync_dev_a"
    $SyncDataB = Join-Path $Work "sync_dev_b"
    $SyncDriveA = $Drive
    $SyncDriveB = "I:"
    if (Test-Path "$SyncDriveB\") {
        $SyncDriveB = Join-Path $Work "SyncMountB"
    }
    New-Item -ItemType Directory -Force -Path $SyncCloud, $SyncDataA, $SyncDataB | Out-Null
    $sharedKey = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    Invoke-HollowCli @("init", "--data-dir", $SyncDataA, "--backend", "localdir", "--local-dir", $SyncCloud, "--master-key", $sharedKey) | Out-Null
    Invoke-HollowCli @("init", "--data-dir", $SyncDataB, "--backend", "localdir", "--local-dir", $SyncCloud, "--master-key", $sharedKey) | Out-Null

    $procA = $null
    $procB = $null
    try {
        $argsA = @("mount", "--data-dir", $SyncDataA, "--mode", "fuse", "--volname", "HollowSyncA", "--sync", "--device-id", "win-dev-a", "--sync-interval", "0s", "--quiescence", "1s", "--tiny-quiescence", "1s", "--auto-gc", "0s", "--auto-snapshot=false", "--min-free-mb", "0", $SyncDriveA)
        $argsB = @("mount", "--data-dir", $SyncDataB, "--mode", "fuse", "--volname", "HollowSyncB", "--sync", "--device-id", "win-dev-b", "--sync-interval", "0s", "--quiescence", "1s", "--tiny-quiescence", "1s", "--auto-gc", "0s", "--auto-snapshot=false", "--min-free-mb", "0", $SyncDriveB)
        $procA = Start-Process -FilePath $HollowBin -ArgumentList $argsA -PassThru -WindowStyle Hidden
        $procB = Start-Process -FilePath $HollowBin -ArgumentList $argsB -PassThru -WindowStyle Hidden

        $probeA = Get-MountProbe $SyncDriveA
        $probeB = Get-MountProbe $SyncDriveB
        for ($i = 0; $i -lt 100; $i++) {
            if ((Test-Path (Join-Path $SyncDataA "hollow.sock")) -and (Test-Path $probeA) -and (Test-Path (Join-Path $SyncDataB "hollow.sock")) -and (Test-Path $probeB)) { break }
            Start-Sleep -Milliseconds 150
        }
        if (-not (Test-Path $probeA) -or -not (Test-Path $probeB)) { throw "W8 failed to mount dual WinFsp sync drives!" }

        # 1. Create /shared/doc.txt on Drive A -> sync -> verify on Drive B!
        New-Item -ItemType Directory -Force -Path (Join-Path $probeA "shared") | Out-Null
        [System.IO.File]::WriteAllText((Join-Path $probeA "shared\doc.txt"), "base-v0")
        Invoke-HollowCli @("sync", "now", "--data-dir", $SyncDataA) | Out-Null
        Invoke-HollowCli @("sync", "now", "--data-dir", $SyncDataB) | Out-Null
        if ([System.IO.File]::ReadAllText((Join-Path $probeB "shared\doc.txt")) -ne "base-v0") { throw "W8 initial sync mismatch!" }

        # 2. Divergent offline concurrent edits on BOTH WinFsp drives + Option A concurrent mkdir 'team'!
        [System.IO.File]::WriteAllText((Join-Path $probeA "shared\doc.txt"), "edited-on-win-dev-a")
        [System.IO.File]::WriteAllText((Join-Path $probeB "shared\doc.txt"), "edited-on-win-dev-b")
        New-Item -ItemType Directory -Force -Path (Join-Path $probeA "team") | Out-Null
        [System.IO.File]::WriteAllText((Join-Path $probeA "team\a.txt"), "alpha")
        New-Item -ItemType Directory -Force -Path (Join-Path $probeB "team") | Out-Null
        [System.IO.File]::WriteAllText((Join-Path $probeB "team\b.txt"), "beta")

        # Two sync rounds converge both drives
        Invoke-HollowCli @("sync", "now", "--data-dir", $SyncDataA) | Out-Null
        Invoke-HollowCli @("sync", "now", "--data-dir", $SyncDataB) | Out-Null
        Invoke-HollowCli @("sync", "now", "--data-dir", $SyncDataA) | Out-Null

        # Option A merged dir 'team' has BOTH a.txt and b.txt on BOTH WinFsp drives!
        if ([System.IO.File]::ReadAllText((Join-Path $probeA "team\b.txt")) -ne "beta") { throw "W8 Option A merge missing team\b.txt on A!" }
        if ([System.IO.File]::ReadAllText((Join-Path $probeB "team\a.txt")) -ne "alpha") { throw "W8 Option A merge missing team\a.txt on B!" }

        # Conflict preserved BOTH versions on BOTH drives; deleting conflict copy on Drive B resolves it on Drive A!
        $confs = Invoke-HollowCli @("sync", "conflicts", "--data-dir", $SyncDataB, "--json") | ConvertFrom-Json
        if ($confs.Count -ne 1) { throw "W8 expected 1 conflict, got $($confs.Count)" }
        $confRel = $confs[0].path.TrimStart("/").Replace("/", "\")
        $confFullB = Join-Path $probeB $confRel
        if (-not (Test-Path $confFullB)) { throw "W8 conflict file not visible on WinFsp Drive B: $confFullB" }
        Remove-Item -Force $confFullB
        Invoke-HollowCli @("sync", "now", "--data-dir", $SyncDataB) | Out-Null
        Invoke-HollowCli @("sync", "now", "--data-dir", $SyncDataA) | Out-Null
        $confsAfter = Invoke-HollowCli @("sync", "conflicts", "--data-dir", $SyncDataA, "--json") | ConvertFrom-Json
        if ($confsAfter.Count -ne 0) { throw "W8 conflict still present on Drive A after delete on Drive B!" }

        Write-Host "[W8 PASS] Live Dual-Device WinFsp CRDT Sync ($SyncDriveA <-> $SyncDriveB): concurrent edits, conflict delete resolution, & Option A dir merge 100% verified!"
    } finally {
        if ($null -ne $procA -and -not $procA.HasExited) { Stop-Process -Id $procA.Id -Force -ErrorAction SilentlyContinue }
        if ($null -ne $procB -and -not $procB.HasExited) { Stop-Process -Id $procB.Id -Force -ErrorAction SilentlyContinue }
        Start-Sleep -Milliseconds 500
    }
    # --- W9: Native NTFS Local Directory Bidirectional Sync (sync-dir) + One-Way Backup (Zero WinFsp!) ---
    $DirCloud = Join-Path $Work "dirsync_cloud"
    $DirDataA = Join-Path $Work "dirsync_dev_a"
    $DirDataB = Join-Path $Work "dirsync_dev_b"
    $NativeA  = Join-Path $Work "NativeNotesA"
    $NativeB  = Join-Path $Work "NativeNotesB"
    $BackupSrc = Join-Path $Work "BackupSource"
    $RestoreOut = Join-Path $Work "BackupRestored"
    New-Item -ItemType Directory -Force -Path $DirCloud, $DirDataA, $DirDataB, $NativeA, $NativeB, $BackupSrc, $RestoreOut | Out-Null

    $dirKey = "11223344556677889900aabbccddeeff11223344556677889900aabbccddeeff"
    Invoke-HollowCli @("init", "--data-dir", $DirDataA, "--backend", "localdir", "--local-dir", $DirCloud, "--master-key", $dirKey) | Out-Null
    Invoke-HollowCli @("init", "--data-dir", $DirDataB, "--backend", "localdir", "--local-dir", $DirCloud, "--master-key", $dirKey) | Out-Null
    Invoke-HollowCli @("sync", "add", "--data-dir", $DirDataA, $NativeA, "/notes") | Out-Null
    Invoke-HollowCli @("sync", "add", "--data-dir", $DirDataB, $NativeB, "/notes") | Out-Null
    Invoke-HollowCli @("backup", "add", "--data-dir", $DirDataA, "--policy", "mirror", "--snapshot=true", $BackupSrc, "/backups/src") | Out-Null

    # 1. Native NTFS bidirectional sync + concurrent edit conflict + delete resolution + read-only replace
    [System.IO.File]::WriteAllText((Join-Path $NativeA "memo.md"), "win-base")
    New-Item -ItemType Directory -Force -Path (Join-Path $NativeA "sub") | Out-Null
    [System.IO.File]::WriteAllText((Join-Path $NativeA "sub\ro.txt"), "ro-v1")
    Invoke-HollowCli @("sync", "now", "--data-dir", $DirDataA, "--device-id", "win-ntfs-a") | Out-Null
    Invoke-HollowCli @("sync", "now", "--data-dir", $DirDataB, "--device-id", "win-ntfs-b") | Out-Null
    if ([System.IO.File]::ReadAllText((Join-Path $NativeB "memo.md")) -ne "win-base") { throw "W9 initial native sync mismatch!" }

    # Mark sub\ro.txt read-only on B, update on A + create concurrent edit on memo.md + hold an exclusive lock on locked.txt!
    (Get-Item (Join-Path $NativeB "sub\ro.txt")).Attributes = [System.IO.FileAttributes]::ReadOnly
    [System.IO.File]::WriteAllText((Join-Path $NativeA "sub\ro.txt"), "ro-v2")
    [System.IO.File]::WriteAllText((Join-Path $NativeA "memo.md"), "win-edit-a")
    [System.IO.File]::WriteAllText((Join-Path $NativeB "memo.md"), "win-edit-b")
    [System.IO.File]::WriteAllText((Join-Path $NativeA "locked.txt"), "locked-v1")
    Invoke-HollowCli @("sync", "now", "--data-dir", $DirDataA) | Out-Null
    Invoke-HollowCli @("sync", "now", "--data-dir", $DirDataB) | Out-Null
    Invoke-HollowCli @("sync", "now", "--data-dir", $DirDataA) | Out-Null

    if ([System.IO.File]::ReadAllText((Join-Path $NativeB "sub\ro.txt")) -ne "ro-v2") { throw "W9 NTFS read-only replace failed!" }

    # Hold exclusive lock on locked.txt on B while A updates it -> B must defer cleanly without failing sync, then converge on unlock!
    [System.IO.File]::WriteAllText((Join-Path $NativeA "locked.txt"), "locked-v2")
    Invoke-HollowCli @("sync", "now", "--data-dir", $DirDataA) | Out-Null
    $lockStream = [System.IO.File]::Open((Join-Path $NativeB "locked.txt"), [System.IO.FileMode]::Open, [System.IO.FileAccess]::ReadWrite, [System.IO.FileShare]::None)
    try {
        $defRep = Invoke-HollowCli @("sync", "now", "--data-dir", $DirDataB, "--json") | ConvertFrom-Json
        if ($defRep.folders[0].deferred_locked.Count -lt 1) { throw "W9 expected locked.txt to be deferred on Windows lock!" }
    } finally {
        $lockStream.Close()
    }
    Invoke-HollowCli @("sync", "now", "--data-dir", $DirDataB) | Out-Null
    if ([System.IO.File]::ReadAllText((Join-Path $NativeB "locked.txt")) -ne "locked-v2") { throw "W9 locked.txt did not converge after unlock!" }

    # Resolve conflict by deleting conflict file natively on B
    $w9Confs = Invoke-HollowCli @("sync", "conflicts", "--data-dir", $DirDataB, "--prefix", "/notes", "--json") | ConvertFrom-Json
    if ($w9Confs.Count -ne 1) { throw "W9 expected 1 conflict, got $($w9Confs.Count)" }
    $w9ConfRel = $w9Confs[0].path.Substring("/notes/".Length).Replace("/", "\")
    Remove-Item -Force (Join-Path $NativeB $w9ConfRel)
    Invoke-HollowCli @("sync", "now", "--data-dir", $DirDataB) | Out-Null
    Invoke-HollowCli @("sync", "now", "--data-dir", $DirDataA) | Out-Null
    $w9ConfsAfter = Invoke-HollowCli @("sync", "conflicts", "--data-dir", $DirDataA, "--prefix", "/notes", "--json") | ConvertFrom-Json
    if ($w9ConfsAfter.Count -ne 0) { throw "W9 conflict remained after delete!" }

    # 2. One-way encrypted backup -> delete locally -> restore v1 snapshot on B!
    [System.IO.File]::WriteAllText((Join-Path $BackupSrc "vault-doc.txt"), "backup-v1-windows")
    $bkpRep = Invoke-HollowCli @("backup", "run", "--data-dir", $DirDataA, "--json") | ConvertFrom-Json
    $snap1 = $bkpRep.folders[0].snapshot_id
    if ([string]::IsNullOrEmpty($snap1)) { throw "W9 backup failed to create snapshot!" }
    Remove-Item -Force (Join-Path $BackupSrc "vault-doc.txt")
    Invoke-HollowCli @("backup", "run", "--data-dir", $DirDataA) | Out-Null
    Invoke-HollowCli @("backup", "restore", "--data-dir", $DirDataB, $snap1, $RestoreOut) | Out-Null
    if ([System.IO.File]::ReadAllText((Join-Path $RestoreOut "vault-doc.txt")) -ne "backup-v1-windows") { throw "W9 backup snapshot restore mismatch!" }

    Write-Host "[W9 PASS] Native NTFS sync-dir (conflicts, read-only replace, Windows file-lock deferral) + one-way backup & snapshot restore verified!"
    Write-Host "=== [PASS] Tier-2 Live Windows 11 + WinFsp Suite COMPLETE (W1-W9) ==="
} finally {
    Stop-HollowMount
    Remove-Item -Recurse -Force $Work -ErrorAction SilentlyContinue
}
