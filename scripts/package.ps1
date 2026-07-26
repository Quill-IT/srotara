param(
  [Parameter(Mandatory = $true)][string]$Binary,
  [Parameter(Mandatory = $true)][string]$Target,
  [Parameter(Mandatory = $true)][string]$OutputDirectory,
  [string]$Version = "0.1.0-alpha.1"
)

$ErrorActionPreference = "Stop"
$RepositoryRoot = Resolve-Path (Join-Path $PSScriptRoot "..")
$BinaryPath = Resolve-Path $Binary
$OutputRoot = New-Item -ItemType Directory -Force -Path $OutputDirectory
$PackageName = "srotara-server-v$Version-$Target"
$Staging = Join-Path $OutputRoot $PackageName
if (Test-Path -LiteralPath $Staging) {
  Remove-Item -Recurse -Force -LiteralPath $Staging
}
New-Item -ItemType Directory -Path $Staging | Out-Null

Copy-Item -LiteralPath $BinaryPath -Destination $Staging
Copy-Item -LiteralPath (Join-Path $RepositoryRoot "LICENSE") -Destination $Staging
Copy-Item -LiteralPath (Join-Path $RepositoryRoot "THIRD_PARTY_NOTICES.md") -Destination $Staging
Copy-Item -LiteralPath (Join-Path $RepositoryRoot "README.md") -Destination $Staging
Copy-Item -LiteralPath (Join-Path $RepositoryRoot "config\srotara.example.yaml") -Destination $Staging
Copy-Item -LiteralPath (Join-Path $RepositoryRoot "config\srotara.production.example.yaml") -Destination $Staging
$Documentation = New-Item -ItemType Directory -Path (Join-Path $Staging "docs")
foreach ($Document in @(
  "installation.md",
  "operations.md",
  "platform-support.md",
  "production-security.md",
  "storage-format-v1.md",
  "upgrade-compatibility.md"
)) {
  Copy-Item -LiteralPath (Join-Path $RepositoryRoot "docs\$Document") -Destination $Documentation
}
Copy-Item -Recurse -LiteralPath (Join-Path $RepositoryRoot "operations") -Destination $Staging
if (Test-Path -LiteralPath (Join-Path $RepositoryRoot "artifacts\sbom")) {
  Copy-Item -Recurse -LiteralPath (Join-Path $RepositoryRoot "artifacts\sbom") -Destination $Staging
}

& $BinaryPath --version | Set-Content -Encoding utf8 (Join-Path $Staging "VERSION.txt")
if ($LASTEXITCODE -ne 0) {
  throw "Packaged binary version check failed"
}

$Archive = Join-Path $OutputRoot "$PackageName.zip"
if (Test-Path -LiteralPath $Archive) {
  Remove-Item -Force -LiteralPath $Archive
}
Compress-Archive -Path (Join-Path $Staging "*") -DestinationPath $Archive
(Get-FileHash -Algorithm SHA256 -LiteralPath $Archive).Hash.ToLowerInvariant() |
  Set-Content -Encoding ascii "$Archive.sha256"
Write-Output $Archive
