# One-line installer for Hollow on Windows (amd64 & arm64, no admin required).
# Usage:
#   irm https://raw.githubusercontent.com/wspl/hollow/main/scripts/install.ps1 | iex
# Optional env vars:
#   $env:HOLLOW_VERSION     = "v0.1.0"
#   $env:HOLLOW_INSTALL_DIR = "$env:LOCALAPPDATA\Programs\hollow"
$ErrorActionPreference = "Stop"

$Repo = "wspl/hollow"
$Arch = switch ([System.Runtime.InteropServices.RuntimeInformation]::OSArchitecture.ToString().ToLowerInvariant()) {
    "x64"   { "amd64" }
    "arm64" { "arm64" }
    default { throw "Unsupported Windows architecture: $_" }
}

if ($env:HOLLOW_VERSION) {
    $Ver = $env:HOLLOW_VERSION
} else {
    $Rel = Invoke-RestMethod -Uri "https://api.github.com/repos/$Repo/releases/latest" -Headers @{ "User-Agent" = "hollow-installer" }
    $Ver = $Rel.tag_name
    if (-not $Ver) { throw "Failed to resolve latest release tag" }
}

$Archive = "hollow_${Ver}_windows_${Arch}.zip"
$BaseUrl = "https://github.com/$Repo/releases/download/$Ver"
$Tmp = Join-Path ([System.IO.Path]::GetTempPath()) ("hollow-install-" + [System.Guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Path $Tmp -Force | Out-Null

try {
    Write-Host "Downloading Hollow $Ver (windows/$Arch)..."
    $ZipPath = Join-Path $Tmp $Archive
    $SumPath = Join-Path $Tmp "checksums.txt"
    Invoke-WebRequest -Uri "$BaseUrl/$Archive" -OutFile $ZipPath -UseBasicParsing
    Invoke-WebRequest -Uri "$BaseUrl/checksums.txt" -OutFile $SumPath -UseBasicParsing

    $Expected = (Get-Content $SumPath | Where-Object { $_ -match "\s$([regex]::Escape($Archive))$" } | ForEach-Object { ($_ -split "\s+")[0] } | Select-Object -First 1)
    if (-not $Expected) { throw "Checksum entry for $Archive not found in checksums.txt" }
    $Actual = (Get-FileHash -Path $ZipPath -Algorithm SHA256).Hash.ToLowerInvariant()
    if ($Actual -ne $Expected.ToLowerInvariant()) {
        throw "Checksum mismatch for $Archive (expected $Expected, got $Actual)"
    }

    Expand-Archive -Path $ZipPath -DestinationPath $Tmp -Force
    $BinSrc = Join-Path $Tmp "hollow_${Ver}_windows_${Arch}\hollow.exe"

    $InstallDir = if ($env:HOLLOW_INSTALL_DIR) { $env:HOLLOW_INSTALL_DIR } else { Join-Path $env:LOCALAPPDATA "Programs\hollow" }
    New-Item -ItemType Directory -Path $InstallDir -Force | Out-Null
    $BinDst = Join-Path $InstallDir "hollow.exe"
    Copy-Item -Path $BinSrc -Destination $BinDst -Force

    # Add to User PATH cleanly if not already present (unless custom temp dir override).
    if (-not $env:HOLLOW_INSTALL_DIR) {
        $UserPath = [Environment]::GetEnvironmentVariable("Path", "User")
        $Entries = if ($UserPath) { $UserPath -split ";" } else { @() }
        if ($Entries -notcontains $InstallDir) {
            $NewPath = if ($UserPath) { "$UserPath;$InstallDir" } else { $InstallDir }
            [Environment]::SetEnvironmentVariable("Path", $NewPath, "User")
            $env:Path = "$env:Path;$InstallDir"
            Write-Host "Added $InstallDir to User PATH (restart terminal if needed)."
        }
    }

    Write-Host "Installed to $BinDst"
    & $BinDst version
} finally {
    Remove-Item -Path $Tmp -Recurse -Force -ErrorAction SilentlyContinue
}
