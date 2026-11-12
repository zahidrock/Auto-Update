@echo off

echo ================================================
echo SHORTS AUTOMATION - COMPLETE PROJECT SETUP
echo ================================================
echo.

echo This script creates the complete project structure
echo for automated Shorts/Video generation from websites.
echo.

echo PROJECT OVERVIEW:
echo - Scrape content from URLs or search topics
echo - Generate engaging Shorts scripts (30-60s)
echo - Convert text to voice using VoiceStudio (local ElevenLabs)
echo - Render 9:16 videos with background + music
 echo - Upload to YouTube Shorts + Facebook Reels
 echo.

echo REQUIRED TOOLS/APIS:
 echo 1. VoiceStudio (local) - Free ElevenLabs alternative
 echo    Download: https://voicestudio.sh/
 echo    Run: bun run dev (at http://localhost:3900)
 echo.
 echo 2. Creatomate - Video rendering API
 echo    Website: https://creatomate.com
 echo    Cost: $39/month (1 project)
 echo.
 echo 3. OpenAI - Script generation
 echo    Website: https://platform.openai.com
 echo    Cost: ~$0.15 per 1M tokens
 echo.
 echo 4. Composio - YouTube/Facebook upload
 echo    Website: https://app.composio.dev
 echo    Cost: Free (connect your accounts)
 echo.
 echo OPTIONAL:
 echo - SerpAPI (web search) or Google Custom Search
 echo - Epidemic Sound for background music
 echo.

echo Files created by this setup:
 echo 1. main.py - Complete automation pipeline
 echo 2. config.yaml - Configuration template
 echo 3. scraper/ - Web scraping module
 echo 4. script_writer/ - AI script generation
 echo 5. voice_generator/ - Voice synthesis with VoiceStudio
 echo 6. video_renderer/ - Creatomate video rendering
 echo 7. uploader/ - YouTube/Facebook upload
 echo 8. SETUP.bat - Windows installation guide
 echo 9. requirements.txt - All Python dependencies
 echo.

echo To run the project:
 echo 1. Install VoiceStudio locally (required)
 echo 2. Get Creatomate API key (paid)
 echo 3. Get OpenAI API key (paid)
 echo 4. Connect YouTube/Facebook to Composio
 echo 5. Configure config.local.yaml with your keys
 echo 6. Run: python main.py --url "YOUR_WEBSITE_URL"
 echo.

echo SETUP COMPLETE!
echo.
echo IMPORTANT NOTES:
echo - First run: pip install -r requirements.txt
echo - Then run: SETUP.bat to see detailed steps
echo - For video rendering, you'll need a Creatomate template
echo - All generated videos will start as "private"
echo.
echo For help: https://github.com/debpalash/VoiceStudio
pause