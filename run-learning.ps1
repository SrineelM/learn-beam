<#
  Runs any single Java example under learning-content/ locally using Gradle's
  resolved Apache Beam classpath (works cleanly on JDK 25 / 21 / 17 + Gradle 9).

  Usage:
    .\run-learning.ps1 learning-content\introduction\introduction-concepts\pipeline-concepts\creating-pipeline\java-example\Task.java
    .\run-learning.ps1 <path-to-java-file> --someOption value
#>
param(
  [Parameter(Mandatory = $true, Position = 0)]
  [string]$JavaFile,

  [Parameter(ValueFromRemainingArguments = $true)]
  [string[]]$PipelineArgs
)

$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
$TargetPath = Resolve-Path $JavaFile
$ClasspathFile = Join-Path $RepoRoot ".beam-classpath.txt"
$BuildDir = Join-Path $RepoRoot ".beam-run-classes"

# 1. Build and cache the Beam runtime classpath once via Gradle
if (-not (Test-Path $ClasspathFile)) {
  Write-Host "Resolving Apache Beam classpath via Gradle (one-time setup)..." -ForegroundColor Cyan
  Push-Location $RepoRoot
  try {
    gradle -q writeBeamClasspath
    if ($LASTEXITCODE -ne 0) {
      throw "Gradle failed to resolve classpath. Check your internet connection and gradle/java setup."
    }
  } finally {
    Pop-Location
  }
}

$Classpath = (Get-Content -Raw $ClasspathFile).Trim()

# 2. Compile just this single learning-content file into a clean output directory
if (Test-Path $BuildDir) {
  Remove-Item -Recurse -Force $BuildDir
}
New-Item -ItemType Directory -Path $BuildDir | Out-Null

Write-Host "Compiling $TargetPath (targeting Java 17 bytecode)..." -ForegroundColor Cyan
javac --release 17 -proc:none -cp $Classpath -d $BuildDir $TargetPath
if ($LASTEXITCODE -ne 0) {
  throw "Compilation failed for $TargetPath"
}

# 3. Detect the public class name (Task, CSVExample, TextIOExample, from_memory, etc.)
$Source = Get-Content -Raw $TargetPath
$ClassName = if ($Source -match 'public\s+class\s+(\w+)') { $Matches[1] } else { [IO.Path]::GetFileNameWithoutExtension($TargetPath) }

# 4. Run on JDK 25 with required module --add-opens flags for Beam DirectRunner
Write-Host "Running $ClassName on DirectRunner..." -ForegroundColor Green
$JvmArgs = @(
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--enable-native-access=ALL-UNNAMED",
  "-cp", "$BuildDir;$Classpath",
  $ClassName
)
if ($PipelineArgs) {
  $JvmArgs += $PipelineArgs
}

& java @JvmArgs
