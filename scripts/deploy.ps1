<#
.SYNOPSIS
    Build -> verify -> stage wheel -> validate -> deploy -> summary for the
    SEC EDGAR ETL Databricks bundle.

    Serverless environment installs read the project wheel from workspace
    files (${workspace.file_path}/wheels/), not from a Unity Catalog volume:
    the library installer fails with ERROR_NO_SUCH_FILE_OR_DIRECTORY on
    /Volumes paths. This script builds the wheel and stages it under wheels/
    so `bundle deploy` syncs it with the rest of the bundle.

    Fails fast at every gate: a stale wheel, a version/filename mismatch,
    invalid auth, or failed validate aborts before deploy.

.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts/deploy.ps1
    powershell -ExecutionPolicy Bypass -File scripts/deploy.ps1 -SkipDeploy   # build/verify/stage/validate only
    powershell -ExecutionPolicy Bypass -File scripts/deploy.ps1 -Profile dev -Target dev
#>
[CmdletBinding()]
param(
    [string]$Profile = "dev",
    [string]$Target = "dev",
    [string]$Dbx = "C:\Users\Vignesh\AppData\Local\Microsoft\WinGet\Links\databricks.exe",
    [switch]$SkipStage,
    [switch]$SkipUpload,   # legacy alias for -SkipStage
    [switch]$SkipDeploy
)

$ErrorActionPreference = "Stop"
$Repo = Split-Path -Parent $PSScriptRoot          # scripts/ -> repo root
Set-Location $Repo
$Py = Join-Path $Repo ".venv\Scripts\python.exe"

function Step([string]$msg) { Write-Host "`n==> $msg" -ForegroundColor Cyan }
function CheckExit([string]$msg) {
    if ($LASTEXITCODE -ne 0) { throw "$msg FAILED (exit $LASTEXITCODE) - aborting before deploy" }
}

# 0. CLI present -------------------------------------------------------------
Step "Databricks CLI"
if (-not (Test-Path $Dbx)) { throw "Databricks CLI not found at $Dbx (pass -Dbx <path>)" }
& $Dbx version

# 1. CLEAN rebuild (never reuse a stale dist/ artifact) ----------------------
Step "Clean rebuild wheel: rm dist + uv build --wheel"
if (Test-Path dist) { Remove-Item -Recurse -Force dist }
& uv build --wheel
CheckExit "uv build"
$whl = Get-ChildItem dist\*.whl | Sort-Object LastWriteTime | Select-Object -Last 1
if (-not $whl) { throw "no wheel produced in dist/" }
Write-Host "built: $($whl.Name)  ($($whl.Length) bytes)"

# 2. VERIFY freshness (hash-match every packaged module vs working tree) -----
Step "Verify wheel matches working tree (verify_wheel.py)"
& $Py scripts\verify_wheel.py
CheckExit "verify_wheel.py (wheel is STALE/INCOMPLETE)"

# 3. Confirm the profile is authenticated/valid ------------------------------
Step "Confirm profile '$Profile' is VALID (current-user me)"
& $Dbx current-user me --profile $Profile | Out-Null
CheckExit "auth check (profile '$Profile' invalid or not logged in)"
Write-Host "profile '$Profile' authenticated OK"

# 4. STAGE the wheel for bundle sync -----------------------------------------
#    `bundle deploy` syncs the working tree to ${workspace.file_path}; the job
#    environment installs the wheel from wheels/ there. Do NOT point the
#    dependency at /Volumes: the serverless library installer cannot read it.
if (-not ($SkipStage -or $SkipUpload)) {
    Step "Stage wheel for bundle sync (wheels/)"
    $yml = Get-Content databricks.yml -Raw
    $m = [regex]::Match($yml, '(?m)^\s*default:\s*(\S+\.whl)\s*$')
    if (-not $m.Success) {
        throw "etl_wheel default (wheel filename) not found in databricks.yml"
    }
    $configured = $m.Groups[1].Value
    if ($configured -ne $whl.Name) {
        throw "databricks.yml etl_wheel default '$configured' != built wheel '$($whl.Name)'; bump the version and filename together."
    }
    $whlDir = Join-Path $Repo "wheels"
    if (Test-Path $whlDir) { Remove-Item -Recurse -Force $whlDir }
    New-Item -ItemType Directory -Path $whlDir | Out-Null
    Copy-Item $whl.FullName (Join-Path $whlDir $whl.Name)
    Get-ChildItem $whlDir | Format-Table Name, Length
} else {
    Write-Host "`n-SkipStage: wheel not staged; the job install fails if wheels/ is stale or missing." -ForegroundColor Yellow
}

# 5. VALIDATE (no workspace changes) -----------------------------------------
Step "bundle validate -t $Target --profile $Profile"
& $Dbx bundle validate -t $Target --profile $Profile
CheckExit "bundle validate"

# 6. DEPLOY + SUMMARY --------------------------------------------------------
if (-not $SkipDeploy) {
    Step "bundle deploy -t $Target --profile $Profile (syncs working tree)"
    & $Dbx bundle deploy -t $Target --profile $Profile
    CheckExit "bundle deploy"

    Step "bundle summary -t $Target --profile $Profile"
    & $Dbx bundle summary -t $Target --profile $Profile
    CheckExit "bundle summary"
    Write-Host "`nDEPLOYED. Re-run the job; the wheel is fresh and synced to workspace files." -ForegroundColor Green
} else {
    Write-Host "`n-SkipDeploy: build/verify/stage/validate done; deploy skipped." -ForegroundColor Yellow
}

Write-Host "`nDONE." -ForegroundColor Green
