@echo off
setlocal

echo Building Kerniva Go-log recovery library and maintainer...
cargo build --release --manifest-path "%~dp0Cargo.toml"
if errorlevel 1 exit /b %ERRORLEVEL%

echo Cargo release outputs: kerniva_engine.dll and kerniva-maintainer.exe
echo Header: include\kerniva_engine.h
