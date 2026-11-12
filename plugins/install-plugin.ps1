<#
.SYNOPSIS
  Install an agent plugin into this project's plugins folder. Nothing lands in the project root.

.USAGE
  .\plugins\install-plugin.ps1 obra/superpowers
  .\plugins\install-plugin.ps1 https://github.com/JuliusBrussee/caveman.git -Ref v4.0.1
  .\plugins\install-plugin.ps1 C:\Users\Samsung\Downloads\my-plugin -Copy
  .\plugins\install-plugin.ps1 owner/repo -DryRun

.NOTES
  Target is always  <project>\plugins\<name>.  After a successful install the plugin is
  registered in  <project>\plugins\.claude-plugin\marketplace.json  (local marketplace
  "project-plugins") when the folder ships a .claude-plugin\plugin.json.
#>
[CmdletBinding()]
param(
  [Parameter(Mandatory = $true, Position = 0)]
  [string]$Source,
  [string]$Ref,
  [switch]$Copy,
  [switch]$DryRun
)

$ErrorActionPreference = 'Stop'

$PluginRoot      = Split-Path -Parent $PSCommandPath
$MarketplaceFile = Join-Path $PluginRoot '.claude-plugin\marketplace.json'

function Get-PluginLeafName([string]$s) {
  $t = $s.TrimEnd('/', '\')
  $i = $t.LastIndexOfAny([char[]]@('/', '\'))
  if ($i -ge 0) { $t = $t.Substring($i + 1) }
  if ($t -like '*.git') { $t = $t.Substring(0, $t.Length - 4) }
  return $t
}

function Get-GitUrl([string]$s) {
  if ($s -match '^(https?://|git@|ssh://|file://|[A-Za-z]:\\|\\\\)') { return $s }
  if ($s -match '^[\w.\-]+/[\w.\-]+$') { return "https://github.com/$s.git" }
  throw "Cannot read source '$s'. Use owner/repo, a git URL, or a local folder with -Copy."
}

function Write-JsonNoBOM([string]$path, $object) {
  $json = $object | ConvertTo-Json -Depth 12
  [System.IO.File]::WriteAllText($path, $json, (New-Object System.Text.UTF8Encoding($false)))
}

# --- resolve destination ---------------------------------------------------
$name = Get-PluginLeafName $Source
$dest = Join-Path $PluginRoot $name
if (-not (Test-Path -LiteralPath $PluginRoot)) {
  New-Item -ItemType Directory -Path $PluginRoot -Force | Out-Null
}
if (Test-Path -LiteralPath $dest) {
  Write-Host "ALREADY THERE  plugins\$name  (update it with: git -C `"$dest`" pull)"
  exit 0
}

Write-Host "TARGET   plugins\$name"
if ($DryRun) {
  Write-Host 'DRY RUN  nothing written.'
  exit 0
}

# --- fetch -----------------------------------------------------------------
if ($Copy) {
  if (-not (Test-Path -LiteralPath $Source)) { throw "Local folder not found: $Source" }
  Copy-Item -LiteralPath $Source -Destination $dest -Recurse -Force
  Write-Host "COPIED   $Source -> plugins\$name"
} else {
  $url = Get-GitUrl $Source
  $git = Get-Command git -ErrorAction SilentlyContinue
  if (-not $git) { throw 'git not found on PATH. Install git or pass -Copy with a downloaded folder.' }
  $cloneArgs = @('clone', '--depth', '1')
  if ($Ref) { $cloneArgs += @('--branch', $Ref) }
  $cloneArgs += @($url, $dest)
  & git @cloneArgs
  if ($LASTEXITCODE -ne 0) {
    if (Test-Path -LiteralPath $dest) { Remove-Item -LiteralPath $dest -Recurse -Force }
    throw "git clone failed for $url"
  }
  Write-Host "CLONED   $url -> plugins\$name"
}

# --- classify + register ---------------------------------------------------
$pluginManifest    = Join-Path $dest '.claude-plugin\plugin.json'
$marketplaceHere   = Join-Path $dest '.claude-plugin\marketplace.json'

if (Test-Path -LiteralPath $marketplaceHere) {
  Write-Host ''
  Write-Host "MARKETPLACE REPO  add it by its own path:"
  Write-Host "  /plugin marketplace add `"$dest`""
  exit 0
}

if (-not (Test-Path -LiteralPath $pluginManifest)) {
  Write-Host ''
  Write-Host 'NOTE  no .claude-plugin\plugin.json found: installed as a skill pack folder.'
  Write-Host '      Not added to the local marketplace.'
  exit 0
}

$manifest = Get-Content -LiteralPath $pluginManifest -Raw | ConvertFrom-Json
$entryName = if ($manifest.name) { $manifest.name } else { $name }

if (-not (Test-Path -LiteralPath $MarketplaceFile)) {
  New-Item -ItemType Directory -Path (Split-Path -Parent $MarketplaceFile) -Force | Out-Null
  $seed = [pscustomobject]@{
    '$schema'     = 'https://anthropic.com/claude-code/marketplace.schema.json'
    name          = 'project-plugins'
    description   = "Local marketplace for every plugin checked out in this project's plugins folder."
    owner         = [pscustomobject]@{ name = 'Samsung' }
    plugins       = @()
  }
  Write-JsonNoBOM $MarketplaceFile $seed
}

$mp = Get-Content -LiteralPath $MarketplaceFile -Raw | ConvertFrom-Json
$plugins = @($mp.plugins)
$source = "./$name"
$existing = $plugins | Where-Object { $_.source -eq $source -or $_.name -eq $entryName }
if ($existing.Count -eq 0) {
  $plugins += [pscustomobject]@{
    name        = $entryName
    description = if ($manifest.description) { $manifest.description } else { "Plugin $entryName" }
    source      = $source
    category    = 'productivity'
  }
  $mp.plugins = $plugins
  Write-JsonNoBOM $MarketplaceFile $mp
  Write-Host "REGISTER $entryName in marketplace project-plugins"
} else {
  Write-Host "REGISTER skip  ($entryName already listed)"
}

Write-Host ''
Write-Host "DONE  install with:"
Write-Host "  /plugin marketplace add `"$PluginRoot`""
Write-Host "  /plugin install $entryName@project-plugins"
