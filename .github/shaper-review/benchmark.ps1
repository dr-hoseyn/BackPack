$ErrorActionPreference = 'Stop'
$root = (Get-Location).Path
$out = Join-Path $env:RUNNER_TEMP 'shaper-bench'
New-Item -ItemType Directory -Force -Path $out | Out-Null
$log = Join-Path $out 'raw.txt'
$benchSource = Join-Path $root '.github/shaper-review/wssmux_test.go'
$fixture = Get-Content -LiteralPath 'third_party/smux/shaper_test.go' -Raw
$queueBenchmark = $fixture.Substring($fixture.IndexOf('func BenchmarkShaperQueue('))

function Invoke-Logged([string]$program, [string[]]$arguments) {
    $shellArguments = ($arguments | ForEach-Object { "'" + $_.Replace("'", "''") + "'" }) -join ' '
    "$(Get-Location)> $program $shellArguments" | Tee-Object -FilePath $log -Append
    & $program @arguments 2>&1 | Tee-Object -FilePath $log -Append
    if ($LASTEXITCODE -ne 0) { throw "$program exited with $LASTEXITCODE" }
}

Invoke-Logged 'go' @('version')
Invoke-Logged 'go' @('env', 'GOOS', 'GOARCH')
"PARENT_SHA=$env:PARENT_SHA CANDIDATE_SHA=$env:CANDIDATE_SHA GOMAXPROCS=$env:GOMAXPROCS" | Tee-Object -FilePath $log -Append
$revisions = @{ parent = $env:PARENT_SHA; pr = $env:CANDIDATE_SHA }
foreach ($variant in 'parent','pr') {
    $path = Join-Path $env:RUNNER_TEMP "shaper-$variant"
    Invoke-Logged 'git' @('worktree','add','--detach',$path,$revisions[$variant])
    if ($variant -eq 'parent') {
        $test = Join-Path $path 'third_party/smux/shaper_review_bench_test.go'
        @('package smux', 'import "testing"', $queueBenchmark) |
            Set-Content -LiteralPath $test -Encoding utf8NoBOM
    }
    Copy-Item -LiteralPath $benchSource -Destination (Join-Path $path 'internal/utils/network/shaper_review_bench_test.go')
    Push-Location (Join-Path $path 'third_party/smux')
    try {
        Invoke-Logged 'go' @('test','-c','-o',(Join-Path $out "smux-$variant.exe"))
    } finally { Pop-Location }
    Push-Location $path
    try {
        Invoke-Logged 'go' @('test','-c','-o',(Join-Path $out "wssmux-$variant.exe"),'./internal/utils/network')
    } finally { Pop-Location }
}
for ($sample = 1; $sample -le 7; $sample++) {
    $order = if (($sample % 2) -eq 1) { 'parent','pr' } else { 'pr','parent' }
    foreach ($variant in $order) {
        "sample=$sample variant=$variant" | Tee-Object -FilePath $log -Append
        Invoke-Logged (Join-Path $out "smux-$variant.exe") @(
            '-test.run=^$', '-test.bench=^(BenchmarkShaperQueue|BenchmarkConnSmux)$', '-test.benchmem',
            '-test.benchtime=500ms', '-test.cpu=4', '-test.timeout=90s'
        )
        Invoke-Logged (Join-Path $out "wssmux-$variant.exe") @(
            '-test.run=^$', '-test.bench=^BenchmarkWSMuxShaperReview$', '-test.benchmem',
            '-test.benchtime=2s', '-test.cpu=4', '-test.timeout=90s'
        )
    }
}
