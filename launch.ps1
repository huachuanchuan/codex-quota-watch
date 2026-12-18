$ErrorActionPreference = 'Stop'
try {
    $runtime = Get-Command node.exe -ErrorAction SilentlyContinue
    if ($runtime) {
        $nodePath = $runtime.Source
    } else {
        $package = Get-AppxPackage OpenAI.Codex | Sort-Object Version -Descending | Select-Object -First 1
        if (-not $package) { throw '未找到Node.js或Codex，请先安装其中之一。' }
        $nodePath = Join-Path $package.InstallLocation 'app\resources\cua_node\bin\node.exe'
        if (-not (Test-Path -LiteralPath $nodePath)) { throw '未找到Codex内置Node.js。' }
    }
    & $nodePath (Join-Path $PSScriptRoot 'codex-quota-watch.cjs') @args
    exit $LASTEXITCODE
} catch {
    Write-Host $_.Exception.Message -ForegroundColor Red
    exit 1
}
