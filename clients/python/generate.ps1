$ErrorActionPreference = "Stop"
$RepositoryRoot = Resolve-Path (Join-Path $PSScriptRoot "..\..")
$Output = Join-Path $PSScriptRoot "generated"
$Python = "python"
$VirtualEnvironmentPython = Join-Path $RepositoryRoot ".venv\Scripts\python.exe"
if (Test-Path -LiteralPath $VirtualEnvironmentPython) {
  $Python = $VirtualEnvironmentPython
}
New-Item -ItemType Directory -Force -Path $Output | Out-Null
& $Python -m grpc_tools.protoc `
  "-I$(Join-Path $RepositoryRoot 'proto')" `
  "--python_out=$Output" `
  "--grpc_python_out=$Output" `
  (Join-Path $RepositoryRoot "proto\srotara\v1\srotara.proto")
if ($LASTEXITCODE -ne 0) {
  throw "Python Protobuf generation failed"
}
