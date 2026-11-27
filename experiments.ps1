[CmdletBinding()]
param(
    [ValidateSet('all', 'consumer', 'brokers', 'keys')]
    [string]$Experiment = 'all'
)

$ErrorActionPreference = 'Stop'
Set-Location -LiteralPath $PSScriptRoot
$outputDir = Join-Path $PSScriptRoot ('evidence/raw/' + (Get-Date -Format 'yyyyMMdd-HHmmss'))
New-Item -ItemType Directory -Path $outputDir -Force | Out-Null
$producers = @('producer-1', 'producer-2', 'producer-3')
$previousEnv = @{}
foreach ($name in @('KEY_MODE', 'COMMIT_INTERVAL_MS', 'COMMIT_LOG', 'CONSUMER_RESTART_POLICY', 'EVENTS_PER_SECOND', 'PROCESSING_DELAY_MS', 'NO_COLOR')) {
    $previousEnv[$name] = [Environment]::GetEnvironmentVariable($name)
}
$env:NO_COLOR = '1'

function Note([string]$Message) {
    $Message | Tee-Object -FilePath $script:evidenceFile -Append | Out-Host
}

function Compose([string[]]$Arguments, [switch]$AllowFailure) {
    $ErrorActionPreference = 'Continue'
    $PSNativeCommandUseErrorActionPreference = $false
    $output = & docker compose --ansi never -p $script:project @Arguments 2>&1
    $script:composeExitCode = $LASTEXITCODE
    if ($script:composeExitCode -ne 0 -and -not $AllowFailure) {
        throw "docker compose $($Arguments -join ' ') failed ($script:composeExitCode): $($output -join [Environment]::NewLine)"
    }
    @($output | ForEach-Object { "$_" })
}

function BringUp([string]$Name, [string]$Mode, [int]$CommitMs, [bool]$VerboseCommit) {
    $script:project = "itmo-kafka-$Name-$($outputDir | Split-Path -Leaf)"
    $script:evidenceFile = Join-Path $outputDir "$Name.txt"
    $env:KEY_MODE = $Mode
    $env:COMMIT_INTERVAL_MS = "$CommitMs"
    $env:COMMIT_LOG = [string][int]$VerboseCommit
    $env:CONSUMER_RESTART_POLICY = 'on-failure'
    if ($Name -eq 'consumer') { $env:CONSUMER_RESTART_POLICY = 'no' }
    $env:EVENTS_PER_SECOND = '35'
    $env:PROCESSING_DELAY_MS = '16'
    Note "Project=$script:project KEY_MODE=$Mode $(Get-Date -Format o)"
    $lines = Compose @('up', '-d', '--build')
    $lines | Out-Host
}

function Topic([string]$Broker) {
    Compose @('exec', '-T', $Broker, '/opt/kafka/bin/kafka-topics.sh',
        '--bootstrap-server', 'localhost:19092', '--describe', '--topic', '^events$') -AllowFailure
}

function Group([string]$Broker) {
    Compose @('exec', '-T', $Broker, '/opt/kafka/bin/kafka-consumer-groups.sh',
        '--bootstrap-server', 'localhost:19092', '--describe', '--group', 'events-processor') -AllowFailure
}

function WaitFor([scriptblock]$Probe, [string]$Label, [int]$Seconds = 70) {
    $deadline = (Get-Date).AddSeconds($Seconds)
    do {
        $result = @(& $Probe)
        if ($result.Count -gt 0) { return $result }
        Start-Sleep -Milliseconds 850
    } while ((Get-Date) -lt $deadline)
    throw "Timed out: $Label"
}

function DrainAndVerify {
    Compose (@('stop') + $producers) | Out-Host
    $deadline = (Get-Date).AddSeconds(150)
    do {
        $result = @(Compose @('run', '--rm', '-T', '--no-deps', 'verify') -AllowFailure)
        if ($script:composeExitCode -eq 0) {
            Note ($result -join [Environment]::NewLine)
            return
        }
        Start-Sleep -Seconds 2
    } while ((Get-Date) -lt $deadline)
    Note ($result -join [Environment]::NewLine)
    throw 'verify did not reach VERIFY OK after stopping the producers'
}

function RunConsumerExperiment {
    try {
        BringUp 'consumer' 'user_id' 10000 $true
        Note 'Hypothesis: the new owner resumes from the committed next offset. Sink writes after that checkpoint are replayed and deduplicated.'
        WaitFor {
            $logs = @(Compose @('logs', '--no-log-prefix', '--tail', '80', 'consumer-1'))
            $lastCommit = $logs | Select-String 'COMMIT worker=1 reason=timer' | Select-Object -Last 1
            $lastSink = $logs | Select-String 'SINK worker=1' | Select-Object -Last 1
            if ($lastCommit -and $lastSink -and $lastSink.LineNumber -gt $lastCommit.LineNumber + 4) {
                'checkpoint followed by sink writes'
            }
        } 'consumer-1 committed an offset and saved further events' | Out-Null
        Note 'ACTION docker compose kill -s SIGKILL consumer-1'
        Compose @('kill', '-s', 'SIGKILL', 'consumer-1') | Out-Host
        $killedLogs = @(Compose @('logs', '--no-log-prefix', '--tail', '100', 'consumer-1'))
        $lastCommit = $killedLogs | Select-String 'COMMIT worker=1 reason=timer' | Select-Object -Last 1
        $lastSink = $killedLogs | Select-String 'SINK worker=1' | Select-Object -Last 1
        $position = [regex]::Match($lastCommit.Line, 'events\[(\d+)\] next=(\d+)')
        if (-not $position.Success) { throw 'Could not read the killed consumer checkpoint' }
        $partition = $position.Groups[1].Value
        $offset = $position.Groups[2].Value
        Note $lastCommit.Line
        Note $lastSink.Line
        $rebalance = WaitFor {
            $logs = @(Compose @('logs', '--no-log-prefix', 'consumer-2', 'consumer-3'))
            $firstRead = $logs | Select-String "FIRST_READ worker=(2|3) events\[$partition\] offset=$offset(?:\s|$)" | Select-Object -Last 1
            if ($firstRead) {
                $worker = $firstRead.Matches[0].Groups[1].Value
                $assigned = $logs | Select-String "ASSIGNED worker=$worker " |
                    Where-Object LineNumber -LT $firstRead.LineNumber | Select-Object -Last 1
                $duplicate = $logs | Select-String "DEDUP worker=$worker events\[$partition\]@" |
                    Where-Object LineNumber -GE $firstRead.LineNumber | Select-Object -First 1
                if ($assigned -and $duplicate) {
                    @($assigned.Line, $firstRead.Line, $duplicate.Line)
                }
            }
        } 'another consumer reads the killed consumer checkpoint and deduplicates a replay'
        Note ($rebalance -join [Environment]::NewLine)
        DrainAndVerify
        Note ((Group 'kafka-1') -join [Environment]::NewLine)
    }
    finally { Compose @('down') -AllowFailure | Out-Host }
}

function RunBrokerExperiment {
    try {
        BringUp 'brokers' 'user_id' 2000 $true
        Note 'Hypothesis: two controllers still form a quorum and two ISR replicas allow acks=all. One remaining node cannot form a quorum or meet min ISR.'
        WaitFor {
            if ((Compose @('logs', '--no-log-prefix', '--tail', '20', 'producer-1')) -match 'PRODUCED') { 'Load started' }
        } 'first acknowledged producer deliveries' | ForEach-Object { Note $_ }
        $before = @(Topic 'kafka-1')
        Note ($before -join [Environment]::NewLine)
        $first = [regex]::Match(($before -join "`n"), 'Partition:\s*0\s+Leader:\s*([123])')
        if (-not $first.Success) { throw 'Could not identify the original leader of partition 0' }
        $firstBroker = "kafka-$($first.Groups[1].Value)"
        $remaining = @('kafka-1', 'kafka-2', 'kafka-3') | Where-Object { $_ -ne $firstBroker }
        $secondBroker = $remaining[0]
        $lastBroker = $remaining[1]
        Note "ACTION stop $firstBroker (leader of events[0])"
        Compose @('stop', $firstBroker) | Out-Host
        $reduced = WaitFor {
            $lines = @(Topic $secondBroker)
            $details = @($lines | Select-String 'Partition:\s*[012]\s+Leader:\s*[123].*Isr:\s*\d,\d(?:\s|$)')
            if ($details.Count -eq 3 -and ($lines -join "`n") -notmatch "Leader:\s*$($first.Groups[1].Value)(?:\s|$)") {
                $lines
            }
        } 'a new leader and two in-sync replicas for all partitions'
        Note ($reduced -join [Environment]::NewLine)
        Start-Sleep -Seconds 5
        Note ((Compose @('logs', '--no-log-prefix', '--tail', '5', 'producer-1')) -join [Environment]::NewLine)
        Note "ACTION stop $secondBroker"
        $stoppedAt = (Get-Date).ToUniversalTime().ToString('o')
        Compose @('stop', $secondBroker) | Out-Host
        $failed = WaitFor {
            (Compose @('logs', '--no-log-prefix', '--since', $stoppedAt, 'producer-1')) |
                Select-String 'DELIVERY_FAILED|PRODUCER_RETRY' | Select-Object -Last 4 | ForEach-Object Line
        } 'producer reports failed deliveries'
        Note ($failed -join [Environment]::NewLine)
        $outageConsumers = @(Compose @('logs', '--no-log-prefix', '--since', $stoppedAt,
            'consumer-1', 'consumer-2', 'consumer-3') |
            Select-String 'COMMIT_FAILED|GroupCoordinator|POLL|LOST|SINK' |
            Select-Object -Last 10 | ForEach-Object Line)
        if ($outageConsumers.Count) {
            Note ($outageConsumers -join [Environment]::NewLine)
        }
        else {
            Note 'No sink writes or coordinator errors were logged by consumers in this sample.'
        }
        Note "ACTION start $secondBroker to restore a two-node quorum"
        $restartedAt = (Get-Date).ToUniversalTime().ToString('o')
        Compose @('start', $secondBroker) | Out-Host
        $quorum = WaitFor {
            $lines = @(Topic $secondBroker)
            if (@($lines | Select-String 'Partition:\s*[012]\s+Leader:\s*[123].*Isr:\s*\d,\d(?:\s|$)').Count -eq 3) {
                $lines
            }
        } 'two live brokers regain leadership and ISR' 120
        Note ($quorum -join [Environment]::NewLine)
        Note "ACTION start $firstBroker to restore all three replicas"
        Compose @('start', $firstBroker) | Out-Host
        $recovered = WaitFor {
            $lines = @(Topic $firstBroker)
            if (@($lines | Select-String 'Isr:\s*\d,\d,\d(?:\s|$)').Count -eq 3) { $lines }
        } 'all three replicas regain ISR' 120
        Note ($recovered -join [Environment]::NewLine)
        $newDeliveries = WaitFor {
            (Compose @('logs', '--no-log-prefix', '--since', $restartedAt, 'producer-1')) |
                Select-String 'PRODUCED' | Select-Object -Last 2 | ForEach-Object Line
        } 'producer confirms new deliveries after recovery'
        Note ($newDeliveries -join [Environment]::NewLine)
        DrainAndVerify
        Note ((Group $lastBroker) -join [Environment]::NewLine)
    }
    catch {
        Note ((Compose @('ps', '-a') -AllowFailure) -join [Environment]::NewLine)
        Note ((Compose @('logs', '--tail', '25', 'kafka-1', 'kafka-2', 'kafka-3') -AllowFailure) -join [Environment]::NewLine)
        throw
    }
    finally { Compose @('down') -AllowFailure | Out-Host }
}

function RunKeyExperiment([string]$Mode) {
    try {
        BringUp "keys-$Mode" $Mode 2000 $false
        Note 'Hypothesis: a stable user_id key preserves order within each user. Keyless records can cross partitions and finish out of order.'
        Start-Sleep -Seconds 25
        DrainAndVerify
    }
    finally { Compose @('down') -AllowFailure | Out-Host }
}

try {
    if ($Experiment -in @('all', 'consumer')) { RunConsumerExperiment }
    if ($Experiment -in @('all', 'brokers')) { RunBrokerExperiment }
    if ($Experiment -in @('all', 'keys')) {
        RunKeyExperiment 'user_id'
        RunKeyExperiment 'none'
    }
    Write-Host "Evidence: $outputDir"
}
finally {
    foreach ($name in $previousEnv.Keys) {
        [Environment]::SetEnvironmentVariable($name, $previousEnv[$name])
    }
}

