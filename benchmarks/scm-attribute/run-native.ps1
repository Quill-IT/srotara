param(
    [Parameter(Mandatory = $true)]
    [string]$PostgresPassword,
    [int]$Items = 100000,
    [int]$Workers = 16,
    [int]$DurationSeconds = 5,
    [int]$WarmupSeconds = 2,
    [int]$Repetitions = 5,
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

Push-Location $root
try {
    cargo build --release -p srotara-server -p srotara-benchmarks --bin srotara-server --bin scm-native-compare
    if ($LASTEXITCODE -ne 0) {
        throw "Native benchmark build failed with exit code $LASTEXITCODE"
    }

    $env:PGPASSWORD = $PostgresPassword
    $arguments = @(
        (Join-Path $PSScriptRoot 'benchmark.py'),
        'native',
        '--items', $Items,
        '--workers', $Workers,
        '--native-duration-seconds', $DurationSeconds,
        '--native-warmup-seconds', $WarmupSeconds,
        '--native-repetitions', $Repetitions,
        '--server', (Join-Path $root 'target\release\srotara-server.exe'),
        '--artifacts', (Join-Path $root 'artifacts\scm-attribute')
    )
    if ($Reset) {
        $arguments += '--reset'
    }
    & (Join-Path $venv 'Scripts\python.exe') @arguments
    if ($LASTEXITCODE -ne 0) {
        throw "Native SCM benchmark failed with exit code $LASTEXITCODE"
    }
}
finally {
    Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue
    Pop-Location
}
