param(
    [Parameter(Mandatory = $true)]
    [string]$PostgresPassword,
    [int]$Items = 100000,
    [int]$Operations = 2000,
    [int]$WarmupOperations = 2000,
    [int]$Workers = 4,
    [switch]$Reset
)

$ErrorActionPreference = 'Stop'
$root = Resolve-Path (Join-Path $PSScriptRoot '..\..')
$bundledPython = 'C:\Users\sidda\.cache\codex-runtimes\codex-primary-runtime\dependencies\python\python.exe'
$python = if (Test-Path $bundledPython) {
    $bundledPython
}
else {
    (Get-Command python -ErrorAction Stop).Source
}
$venv = Join-Path $root 'tmp\scm-attribute-venv'

if (-not (Test-Path (Join-Path $venv 'Scripts\python.exe'))) {
    & $python -m venv $venv
}
& (Join-Path $venv 'Scripts\python.exe') -m pip install --disable-pip-version-check --requirement (Join-Path $PSScriptRoot 'requirements.txt')

$env:PGPASSWORD = $PostgresPassword
try {
    $arguments = @(
        (Join-Path $PSScriptRoot 'benchmark.py'),
        'all',
        '--items', $Items,
        '--operations', $Operations,
        '--warmup-operations', $WarmupOperations,
        '--workers', $Workers,
        '--server', (Join-Path $root 'target\release\srotara-server.exe'),
        '--artifacts', (Join-Path $root 'artifacts\scm-attribute')
    )
    if ($Reset) {
        $arguments += '--reset'
    }
    & (Join-Path $venv 'Scripts\python.exe') @arguments
    if ($LASTEXITCODE -ne 0) {
        throw "SCM benchmark failed with exit code $LASTEXITCODE"
    }
}
finally {
    Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue
}
