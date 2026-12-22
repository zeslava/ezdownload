# install.ps1 — установщик ezdownload (Windows x86_64)
# Использование: irm https://raw.githubusercontent.com/zeslava/ezdownload/main/install.ps1 | iex
$ErrorActionPreference = "Stop"

$Repo   = "zeslava/ezdownload"
$Bin    = "ezdownload"
$Target = "x86_64-pc-windows-msvc"

if ([System.Runtime.InteropServices.RuntimeInformation]::OSArchitecture -ne "X64") {
    Write-Error "Only x86_64 (64-bit) Windows is supported."
    exit 1
}

# ---------- последняя версия ----------
Write-Host "Fetching latest release..."
$Release = Invoke-RestMethod "https://api.github.com/repos/$Repo/releases/latest"
$Version = $Release.tag_name
if (-not $Version) {
    Write-Error "Could not determine the latest release version."
    exit 1
}

Write-Host "Installing $Bin $Version ($Target)..."

# ---------- загрузка ----------
$Filename = "$Bin-$Target.zip"
$BaseUrl  = "https://github.com/$Repo/releases/download/$Version"
$Tmp      = Join-Path $env:TEMP ([System.Guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Path $Tmp | Out-Null

try {
    Invoke-WebRequest -Uri "$BaseUrl/$Filename"        -OutFile "$Tmp\$Filename" -UseBasicParsing
    Invoke-WebRequest -Uri "$BaseUrl\$($Filename).sha256" -OutFile "$Tmp\$($Filename).sha256" -UseBasicParsing

    # ---------- проверка контрольной суммы ----------
    $Expected = (Get-Content "$Tmp\$($Filename).sha256" -First 1).Split()[0].ToLower()
    $Actual   = (Get-FileHash "$Tmp\$Filename" -Algorithm SHA256).Hash.ToLower()
    if ($Expected -ne $Actual) {
        Write-Error "Checksum mismatch: expected $Expected, got $Actual"
        exit 1
    }
    Write-Host "Checksum OK."

    # ---------- распаковка ----------
    Expand-Archive -Path "$Tmp\$Filename" -DestinationPath "$Tmp\dist" -Force

    # ---------- установка ----------
    # По умолчанию ставим в %LOCALAPPDATA%\Programs\ezdownload и добавляем в PATH пользователя.
    $InstallDir = if ($env:INSTALL_DIR) { $env:INSTALL_DIR } else { Join-Path $env:LOCALAPPDATA "Programs\ezdownload" }
    New-Item -ItemType Directory -Force -Path $InstallDir | Out-Null
    Copy-Item "$Tmp\dist\$Bin.exe" "$InstallDir\$Bin.exe" -Force

    $UserPath = [Environment]::GetEnvironmentVariable("Path", "User")
    if (($UserPath -split ";") -notcontains $InstallDir) {
        [Environment]::SetEnvironmentVariable("Path", "$UserPath;$InstallDir", "User")
        Write-Host "Added $InstallDir to user PATH (restart the terminal to take effect)."
    }

    Write-Host ""
    Write-Host "$Bin $Version installed to $InstallDir\$Bin.exe"
}
finally {
    Remove-Item -Recurse -Force $Tmp -ErrorAction SilentlyContinue
}