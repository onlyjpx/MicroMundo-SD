@REM ----------------------------------------------------------------------------
@REM Maven Wrapper startup batch script, version 3.3.2
@REM
@REM Required files:
@REM - .mvn/wrapper/maven-wrapper.properties
@REM
@REM This script will download the Maven Wrapper JAR and the Maven distribution
@REM if needed. No system-wide Maven installation is required.
@REM ----------------------------------------------------------------------------

@echo off
setlocal

set MAVEN_PROJECTBASEDIR=%~dp0
if "%MAVEN_PROJECTBASEDIR%"=="" set MAVEN_PROJECTBASEDIR=.
set MAVEN_PROJECTBASEDIR=%MAVEN_PROJECTBASEDIR:~0,-1%

set WRAPPER_DIR=%MAVEN_PROJECTBASEDIR%\.mvn\wrapper
set WRAPPER_JAR=%WRAPPER_DIR%\maven-wrapper.jar
set WRAPPER_PROPERTIES=%WRAPPER_DIR%\maven-wrapper.properties

if not exist "%WRAPPER_PROPERTIES%" (
  echo [ERROR] Missing %WRAPPER_PROPERTIES%
  exit /b 1
)

@REM Read wrapperUrl from properties
set WRAPPER_URL=
for /f "usebackq tokens=1,* delims==" %%A in ("%WRAPPER_PROPERTIES%") do (
  if "%%A"=="wrapperUrl" set WRAPPER_URL=%%B
)

if "%WRAPPER_URL%"=="" (
  echo [ERROR] wrapperUrl not set in %WRAPPER_PROPERTIES%
  exit /b 1
)

@REM Download maven-wrapper.jar if missing
if not exist "%WRAPPER_JAR%" (
  echo Downloading Maven Wrapper from %WRAPPER_URL%
  powershell -NoProfile -ExecutionPolicy Bypass -Command "& { $ProgressPreference='SilentlyContinue'; $url='%WRAPPER_URL%'; $out='%WRAPPER_JAR%'; (New-Object Net.WebClient).DownloadFile($url, $out) }"
  if errorlevel 1 (
    echo [ERROR] Failed to download Maven Wrapper JAR.
    exit /b 1
  )
)

@REM Find Java
if not defined JAVA_HOME (
  for /f "delims=" %%i in ('where java 2^>NUL') do set JAVA_EXE=%%i
) else (
  set JAVA_EXE=%JAVA_HOME%\bin\java.exe
)

if not exist "%JAVA_EXE%" (
  echo [ERROR] Java not found. Set JAVA_HOME or ensure java is on PATH.
  exit /b 1
)

set MAVEN_USER_HOME=%USERPROFILE%\.m2

"%JAVA_EXE%" -Dmaven.multiModuleProjectDirectory="%MAVEN_PROJECTBASEDIR%" -classpath "%WRAPPER_JAR%" org.apache.maven.wrapper.MavenWrapperMain %*
exit /b %ERRORLEVEL%
