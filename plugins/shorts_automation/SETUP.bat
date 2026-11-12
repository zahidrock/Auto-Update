@echo off
echo ========================================
echo SHORTS AUTOMATION - SETUP SCRIPT
echo ========================================
echo.

echo [1/5] Installing Python packages...
pip install -r requirements.txt
if %ERRORLEVEL% NEQ 0 (
    echo ERROR: Failed to install packages
    pause
    exit /b 1
)

echo [2/5] Installing Playwright browsers...
playwright install chromium
if %ERRORLEVEL% NEQ 0 (
    echo WARNING: Playwright install failed (may still work)
)

echo [3/5] Creating directories...
mkdir output assets\music logs temp
if %ERRORLEVEL% NEQ 0 echo WARNING: Some directories may already exist

echo [4/5] Checking VoiceStudio...
curl -s http://localhost:3900/health >nul 2>&1
if %ERRORLEVEL% NEQ 0 (
    echo WARNING: VoiceStudio not running at http://localhost:3900
    echo Please start VoiceStudio first!
) else (
    echo VoiceStudio is running!
)

echo [5/5] Setup complete!
echo.
echo NEXT STEPS:
echo 1. Copy config.local.yaml.example to config.local.yaml
echo 2. Fill in your API keys:
echo    - OpenAI API Key (https://platform.openai.com)
echo    - Creatomate API Key (https://creatomate.com)
echo    - Facebook Page ID
echo 3. Run: python main.py --help
echo.
echo See SETUP_GUIDE.md for detailed instructions.
pause