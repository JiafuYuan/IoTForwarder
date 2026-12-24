#Requires -Version 7.0
[CmdletBinding()]
param(
    [ValidateSet('win-x64', 'linux-x64')]
    [string[]] $Runtime = @('win-x64', 'linux-x64'),
    [string] $OutputDirectory
)

$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
$projectPath = Join-Path $projectRoot 'IoTForwarder.csproj'
[xml] $project = Get-Content -LiteralPath $projectPath -Raw
$version = [string] $project.Project.PropertyGroup.Version
if ([string]::IsNullOrWhiteSpace($OutputDirectory)) {
    $OutputDirectory = Join-Path $projectRoot "publish/v$version"
}
$releaseDirectory = [System.IO.Path]::GetFullPath($OutputDirectory)
New-Item -ItemType Directory -Path $releaseDirectory -Force | Out-Null

# Stage into a fresh directory so previous config files and logs cannot enter a package.
$stagingDirectory = Join-Path ([System.IO.Path]::GetTempPath()) ("IoTForwarder-publish-" + [guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $stagingDirectory | Out-Null
$archivePaths = [System.Collections.Generic.List[string]]::new()
try {
    foreach ($runtimeId in ($Runtime | Select-Object -Unique)) {
        $runtimeDirectory = Join-Path $stagingDirectory $runtimeId
        dotnet publish $projectPath -c Release -r $runtimeId --self-contained true --nologo `
            -p:PublishSingleFile=true -p:IncludeNativeLibrariesForSelfExtract=true `
            -p:DebugType=None -p:DebugSymbols=false -o $runtimeDirectory
        if ($LASTEXITCODE -ne 0) {
            throw "dotnet publish failed for $runtimeId (exit $LASTEXITCODE)."
        }
        Get-ChildItem -LiteralPath $runtimeDirectory -File -Filter '*.staticwebassets.endpoints.json' | Remove-Item -Force
        if ($runtimeId -eq 'win-x64') {
            Remove-Item -LiteralPath (Join-Path $runtimeDirectory 'web.config') -Force -ErrorAction SilentlyContinue
        }

        Copy-Item -LiteralPath (Join-Path $projectRoot 'README.md') -Destination $runtimeDirectory
        if ($runtimeId -eq 'linux-x64') {
            Copy-Item -LiteralPath (Join-Path $projectRoot 'deploy/iotforwarder.service') -Destination $runtimeDirectory
            $archivePath = Join-Path $releaseDirectory "IoTForwarder-$version-$runtimeId.tar.gz"
            $archiveStream = [System.IO.File]::Create($archivePath)
            $gzipStream = [System.IO.Compression.GZipStream]::new($archiveStream, [System.IO.Compression.CompressionLevel]::Optimal)
            $tarWriter = [System.Formats.Tar.TarWriter]::new($gzipStream)
            try {
                foreach ($file in (Get-ChildItem -LiteralPath $runtimeDirectory -File)) {
                    $entry = [System.Formats.Tar.PaxTarEntry]::new([System.Formats.Tar.TarEntryType]::RegularFile, $file.Name)
                    $entry.Mode = [System.IO.UnixFileMode] 420
                    if ($file.Name -eq 'IoTForwarder') {
                        $entry.Mode = [System.IO.UnixFileMode] 493
                    }
                    $entry.DataStream = [System.IO.File]::OpenRead($file.FullName)
                    try {
                        $tarWriter.WriteEntry($entry)
                    }
                    finally {
                        $entry.DataStream.Dispose()
                    }
                }
            }
            finally {
                $tarWriter.Dispose()
                $gzipStream.Dispose()
                $archiveStream.Dispose()
            }
        }
        else {
            $archivePath = Join-Path $releaseDirectory "IoTForwarder-$version-$runtimeId.zip"
            $temporaryArchive = Join-Path $stagingDirectory "$runtimeId.zip"
            [System.IO.Compression.ZipFile]::CreateFromDirectory($runtimeDirectory, $temporaryArchive)
            Move-Item -LiteralPath $temporaryArchive -Destination $archivePath -Force
        }
        $archivePaths.Add($archivePath)
    }

    $checksums = foreach ($archivePath in $archivePaths) {
        $hash = Get-FileHash -LiteralPath $archivePath -Algorithm SHA256
        "$($hash.Hash.ToLowerInvariant())  $([System.IO.Path]::GetFileName($archivePath))"
    }
    $checksums | Set-Content -LiteralPath (Join-Path $releaseDirectory 'SHA256SUMS.txt') -Encoding utf8NoBOM
    Get-Item -LiteralPath $archivePaths.ToArray() | Select-Object Name, Length, FullName
}
finally {
    # Only the unique temporary directory created by this invocation is removed.
    $resolvedStagingDirectory = [System.IO.Path]::GetFullPath($stagingDirectory)
    $temporaryRoot = [System.IO.Path]::GetFullPath([System.IO.Path]::GetTempPath())
    if ($resolvedStagingDirectory.StartsWith($temporaryRoot, [System.StringComparison]::OrdinalIgnoreCase) `
        -and [System.IO.Path]::GetFileName($resolvedStagingDirectory).StartsWith('IoTForwarder-publish-')) {
        Remove-Item -LiteralPath $resolvedStagingDirectory -Recurse -Force
    }
}
