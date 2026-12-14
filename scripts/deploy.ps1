<#
.SYNOPSIS
    Build -> verify -> upload wheel -> validate -> deploy -> summary for the
    SEC EDGAR ETL Databricks bundle.

    Automates the manual flow AND adds the wheel upload that `bundle deploy`
    does NOT do (the missing step that caused ERROR_NO_SUCH_FILE_OR_DIRECTORY).
    Fails fast at every gate: a stale wheel, invalid auth, or failed validate
    aborts before deploy.

.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts/deploy.ps1
    powershell -ExecutionPolicy Bypass -File scripts/deploy.ps1 -SkipDeploy   # build/verify/upload/validate only
    powershell -ExecutionPolicy Bypass -File scripts/deploy.ps1 -Profile dev -Target dev
#>
[CmdletBinding()]
param(
    [string]$Profile = "dev",
    [string]$Target = "dev",
    [string]$Dbx = "C:\Users\Vignesh\AppData\Local\Microsoft\WinGet\Links\databricks.exe",
    [switch]$SkipUpload,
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

# 4. UPLOAD the wheel to the Volume path the job depends on ------------------
#    bundle deploy syncs code but does NOT upload the wheel; serverless install
#    fails without it. Remote path is read from databricks.yml (etl_wheel) so it
#    always matches the job dependency.
if (-not $SkipUpload) {
    Step "Upload wheel to Volume"
    $yml = Get-Content databricks.yml -Raw
    $m = [regex]::Match($yml, '(?m)^\s*default:\s*(/Volumes/[^\s]+\.whl)')
    if ($m.Success) { $remote = $m.Groups[1].Value }
    else { $remote = "/Volumes/sec/bronze/raw/wheels/$($whl.Name)" }
    $remoteDir = $remote.Substring(0, $remote.LastIndexOf('/'))
    Write-Host "remote target: $remote"
    & $Dbx fs mkdirs $remoteDir --profile $Profile
    CheckExit "fs mkdirs"
    & $Dbx fs cp $whl.FullName $remote --overwrite --profile $Profile
    CheckExit "fs cp (wheel upload)"
    & $Dbx fs ls $remoteDir --profile $Profile
    CheckExit "fs ls (verify upload)"
} else {
    Write-Host "`n-SkipUpload: wheel not uploaded (job install will fail if it is missing)." -ForegroundColor Yellow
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
    Write-Host "`nDEPLOYED. Re-run the job; the wheel is fresh and in place." -ForegroundColor Green
} else {
    Write-Host "`n-SkipDeploy: build/verify/upload/validate done; deploy skipped." -ForegroundColor Yellow
}

Write-Host "`nDONE." -ForegroundColor Green
