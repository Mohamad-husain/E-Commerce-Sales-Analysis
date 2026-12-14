[CmdletBinding()]
param(
    [switch]$Force
)

$ErrorActionPreference = 'Stop'

$projectRoot = Split-Path -Parent $PSScriptRoot
$dataDirectory = Join-Path $projectRoot 'data'
$workbookPath = Join-Path $dataDirectory 'Online Retail.xlsx'
$downloadUrl = 'https://archive.ics.uci.edu/static/public/352/online+retail.zip'

if ((Test-Path -LiteralPath $workbookPath) -and -not $Force) {
    Write-Host "Dataset already exists: $workbookPath"
    Write-Host 'Use .\scripts\download-data.ps1 -Force to download and replace it.'
    exit 0
}

New-Item -ItemType Directory -Path $dataDirectory -Force | Out-Null
$temporaryDirectory = Join-Path ([System.IO.Path]::GetTempPath()) "uci-online-retail-$([guid]::NewGuid().ToString('N'))"
New-Item -ItemType Directory -Path $temporaryDirectory | Out-Null

try {
    $archivePath = Join-Path $temporaryDirectory 'online-retail.zip'
    Invoke-WebRequest -Uri $downloadUrl -OutFile $archivePath
    Expand-Archive -LiteralPath $archivePath -DestinationPath $temporaryDirectory -Force

    $downloadedWorkbook = Get-ChildItem -LiteralPath $temporaryDirectory -Filter 'Online Retail.xlsx' -File -Recurse |
        Select-Object -First 1
    if ($null -eq $downloadedWorkbook) {
        throw "The UCI archive did not contain 'Online Retail.xlsx'."
    }

    Copy-Item -LiteralPath $downloadedWorkbook.FullName -Destination $workbookPath -Force:$Force
    Write-Host "Dataset downloaded to: $workbookPath"
}
finally {
    if (Test-Path -LiteralPath $temporaryDirectory) {
        Remove-Item -LiteralPath $temporaryDirectory -Recurse -Force
    }
}
