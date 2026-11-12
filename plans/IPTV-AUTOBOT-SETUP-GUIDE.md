# GitHub IPTV Autobot - Complete Setup Guide

## Project Overview
This autobot automatically scrapes IPTV channels from multiple Bangladeshi sources, validates them, removes duplicates, optimizes links by response time, and generates an M3U playlist. It runs on GitHub Actions with scheduled automation.

---

## Phase 1: Repository Setup

### Step 1.1: Create GitHub Repository
1. Go to [github.com/new](https://github.com/new)
2. Create repository named: `IPTV-Autobot` (or your preferred name)
3. Initialize with:
   - README.md
   - .gitignore (Python)
   - License (MIT recommended)
4. Clone to your local machine

### Step 1.2: Create Project Directory Structure
```
IPTV-Autobot/
├── .github/
│   └── workflows/
│       └── autobot.yml              # GitHub Actions workflow
├── src/
│   ├── __init__.py
│   ├── main.py                      # Main orchestrator
│   ├── scrapers/
│   │   ├── __init__.py
│   │   ├── aynaott_scraper.py       # AynaOTT source
│   │   ├── jagobd_scraper.py        # JagoBD source
│   │   ├── dhakaflix_scraper.py     # DhakaFLIX source
│   │   ├── bdix_scraper.py          # BDIX-IPTV source
│   │   └── mrgify_scraper.py        # Mrgify-BDIX-IPTV source
│   ├── validators/
│   │   ├── __init__.py
│   │   ├── health_check.py          # Link validation
│   │   ├── duplicate_handler.py     # Remove duplicates
│   │   └── link_optimizer.py        # Speed optimization
│   ├── generators/
│   │   ├── __init__.py
│   │   └── m3u_generator.py         # M3U playlist creation
│   └── utils/
│       ├── __init__.py
│       ├── logger.py                # Logging setup
│       └── config.py                # Configuration
├── output/
│   └── playlist.m3u                 # Generated playlist
├── logs/
│   └── autobot.log                  # Log file
├── requirements.txt                 # Python dependencies
├── config.yaml                      # Configuration file
├── README.md                        # Documentation
└── .gitignore                       # Git ignore rules
```

### Step 1.3: Initialize Python Project
```bash
# Create virtual environment
python -m venv venv

# Activate virtual environment
# On Windows:
venv\Scripts\activate
# On macOS/Linux:
source venv/bin/activate

# Create requirements.txt with dependencies
pip install requests beautifulsoup4 lxml pyyaml

# Save dependencies
pip freeze > requirements.txt
```

---

## Phase 2: Scraper Implementation

### Step 2.1: Reference Repository Analysis

#### AynaOTT Source
- **Repository**: https://github.com/sm-monirulislam/AynaOTT_Auto_Update_Playlist
- **Scraping Method**: Direct channel list extraction
- **Key Patterns**: Parse JSON/HTML responses for channel information
- **Implementation**: Create `aynaott_scraper.py`

#### JagoBD Source
- **Repository**: https://github.com/adibaulbd/jagobd-m3u-generator
- **Scraping Method**: Token-based access with channel m3u endpoint
- **URL Pattern**: `https://app24.jagobd.com.bd/{token}/{channel_m3u}`
- **Key Task**: Extract token and channel list dynamically
- **Implementation**: Create `jagobd_scraper.py`

#### DhakaFLIX Source
- **Repository**: https://github.com/SafinBhuiyan/DhakaFLIX
- **Task**: Identify their data source and scraping method
- **Implementation**: Create `dhakaflix_scraper.py`

#### BDIX-IPTV Source
- **Repository**: https://github.com/saeidrahmanbd/BDIX-IPTV
- **Task**: Identify their data source and scraping method
- **Implementation**: Create `bdix_scraper.py`

#### Mrgify-BDIX-IPTV Source
- **Repository**: https://github.com/abusaeeidx/Mrgify-BDIX-IPTV
- **Task**: Identify their data source and scraping method
- **Implementation**: Create `mrgify_scraper.py`

### Step 2.2: Create Base Scraper Class
File: `src/scrapers/__init__.py`
```python
from abc import ABC, abstractmethod
from typing import List, Dict
import logging

class BaseScraper(ABC):
    def __init__(self, source_name: str):
        self.source_name = source_name
        self.logger = logging.getLogger(source_name)
        self.channels = []
    
    @abstractmethod
    def scrape(self) -> List[Dict]:
        """
        Returns list of channels with structure:
        {
            'name': 'Channel Name',
            'url': 'stream_url',
            'source': 'source_name',
            'logo': 'logo_url (optional)'
        }
        """
        pass
    
    def get_channels(self) -> List[Dict]:
        return self.channels
```

### Step 2.3: Implement Individual Scrapers
Each scraper should:
1. Inherit from `BaseScraper`
2. Implement `scrape()` method
3. Handle errors gracefully
4. Return channels in standard format
5. Log scraping progress and errors

---

## Phase 3: Validation & Optimization

### Step 3.1: Health Check System
File: `src/validators/health_check.py`

Features:
- Test each stream URL for connectivity
- Check response time
- Record status (alive/dead)
- Timeout after 5 seconds per link
- Use concurrent requests for speed

### Step 3.2: Duplicate Removal
File: `src/validators/duplicate_handler.py`

Logic:
- Compare by channel URL (exact match)
- Keep first occurrence
- Group by channel name for manual review
- Log removed duplicates

### Step 3.3: Link Optimizer
File: `src/validators/link_optimizer.py`

Optimization:
- For channels with multiple URLs, test all
- Measure response time for each
- Keep fastest responding link
- Remove dead links
- Prioritize by speed ranking

---

## Phase 4: Playlist Generation

### Step 4.1: M3U Generator
File: `src/generators/m3u_generator.py`

M3U Format:
```
#EXTM3U
#EXTINF:-1 tvg-name="Channel Name" tvg-logo="logo_url" group-title="Group",Channel Name
stream_url
```

Features:
- Sort channels by category
- Include metadata (tvg-name, tvg-logo, group-title)
- Validate M3U syntax
- Output to `output/playlist.m3u`

---

## Phase 5: Orchestration

### Step 5.1: Main Orchestrator
File: `src/main.py`

Workflow:
1. Load configuration
2. Run all scrapers (parallel execution recommended)
3. Merge channels from all sources
4. Run health checks
5. Remove duplicates
6. Optimize links
7. Generate M3U playlist
8. Upload to repository (commit & push)
9. Log results

---

## Phase 6: GitHub Actions Setup

### Step 6.1: Create Workflow File
File: `.github/workflows/autobot.yml`

```yaml
name: IPTV Autobot

on:
  schedule:
    - cron: '0 */6 * * *'  # Run every 6 hours
  workflow_dispatch:       # Allow manual trigger

jobs:
  scrape-and-update:
    runs-on: ubuntu-latest
    
    steps:
      - uses: actions/checkout@v3
      
      - name: Set up Python
        uses: actions/setup-python@v4
        with:
          python-version: '3.10'
      
      - name: Install dependencies
        run: |
          python -m pip install --upgrade pip
          pip install -r requirements.txt
      
      - name: Run autobot
        run: python src/main.py
      
      - name: Commit and push changes
        run: |
          git config --local user.email "action@github.com"
          git config --local user.name "IPTV Autobot"
          git add output/playlist.m3u logs/
          git commit -m "chore: auto-update playlist [$(date +'%Y-%m-%d %H:%M:%S')]" || true
          git push
```

### Step 6.2: Configure GitHub Repository Secrets
1. Go to Settings → Secrets and variables → Actions
2. Create `GITHUB_TOKEN` (automatically available)
3. Add any API tokens needed for scrapers

---

## Phase 7: Configuration

### Step 7.1: Create Configuration File
File: `config.yaml`

```yaml
# Scraper sources
scrapers:
  aynaott:
    enabled: true
    url: ""  # From reference repo
    timeout: 10
  
  jagobd:
    enabled: true
    base_url: "https://app24.jagobd.com.bd"
    timeout: 10
  
  dhakaflix:
    enabled: true
    url: ""  # Identify from repo
    timeout: 10
  
  bdix:
    enabled: true
    url: ""  # Identify from repo
    timeout: 10
  
  mrgify:
    enabled: true
    url: ""  # Identify from repo
    timeout: 10

# Health check settings
health_check:
  enabled: true
  timeout_per_link: 5
  concurrent_requests: 10
  retry_attempts: 2

# Playlist settings
playlist:
  output_path: "output/playlist.m3u"
  group_by_category: true
  sort_alphabetically: true

# Logging
logging:
  level: "INFO"
  log_file: "logs/autobot.log"
  max_log_size: "10MB"
```

---

## Phase 8: Implementation Checklist

### Scraper Development
- [ ] Analyze each reference repository for data sources
- [ ] Create `aynaott_scraper.py` with working extraction logic
- [ ] Create `jagobd_scraper.py` with token/channel handling
- [ ] Create `dhakaflix_scraper.py` with identified source
- [ ] Create `bdix_scraper.py` with identified source
- [ ] Create `mrgify_scraper.py` with identified source
- [ ] Test each scraper independently
- [ ] Handle errors and timeouts

### Validation Layer
- [ ] Implement health check with concurrent requests
- [ ] Implement duplicate detection and removal
- [ ] Implement link speed optimization
- [ ] Test validation logic with sample data

### Generation
- [ ] Create M3U generator with proper format
- [ ] Implement metadata extraction and grouping
- [ ] Test M3U file validity

### Automation
- [ ] Create GitHub Actions workflow
- [ ] Configure schedule (recommended: every 6 hours)
- [ ] Test manual trigger
- [ ] Verify auto-commit and push

### Documentation
- [ ] Write comprehensive README.md
- [ ] Document all configuration options
- [ ] Include troubleshooting guide
- [ ] Document source data structure

---

## Phase 9: Local Testing

### Test Before Deployment
```bash
# Activate virtual environment
source venv/bin/activate  # or venv\Scripts\activate on Windows

# Run main script
python src/main.py

# Check generated playlist
cat output/playlist.m3u

# Check logs
cat logs/autobot.log

# Validate M3U syntax
# (Use online validator or ffmpeg)
```

---

## Phase 10: Deployment Steps

1. **Commit all files to GitHub**
   ```bash
   git add .
   git commit -m "feat: initial IPTV autobot setup"
   git push origin main
   ```

2. **Enable GitHub Actions**
   - Go to repository → Actions tab
   - Enable Actions if disabled

3. **Test Workflow**
   - Manually trigger workflow
   - Monitor execution
   - Check generated playlist

4. **Monitor Performance**
   - Check workflow logs
   - Monitor execution times
   - Adjust schedule if needed

---

## Expected Workflow Output

After successful execution:
- `output/playlist.m3u` - Generated M3U playlist with all channels
- `logs/autobot.log` - Execution logs with statistics
- Repository commits with updated playlist
- GitHub Actions run history

---

## Key Considerations

### Performance
- Use concurrent requests for faster execution
- Implement timeout limits
- Cache data where possible
- Optimize database queries if applicable

### Reliability
- Implement retry logic for failed scrapes
- Handle network errors gracefully
- Log all failures for debugging
- Monitor health checks

### Maintainability
- Document each scraper's specifics
- Keep configuration separate from code
- Use clear logging
- Version control all changes

### Future Enhancements
- Web UI for playlist viewing
- Channel statistics dashboard
- Email notifications for failures
- Discord/Telegram bot notifications
- Database for historical data

---

## Troubleshooting

### GitHub Actions fails with timeout
- Reduce health check concurrency
- Increase timeout values in config
- Check internet connectivity in logs

### No channels found
- Verify scraper URLs are correct
- Check if sources are accessible
- Review reference repositories for changes
- Examine logs for specific errors

### Duplicate links not removed
- Verify duplicate_handler logic
- Check URL normalization
- Review logs for filtering details

### M3U file invalid
- Validate format in generator
- Check for special characters in names
- Test with VLC or similar player
- Review M3U syntax rules

---

## Resources

- M3U Format: https://en.wikipedia.org/wiki/M3U
- GitHub Actions: https://docs.github.com/en/actions
- Python Requests: https://requests.readthedocs.io/
- BeautifulSoup: https://www.crummy.com/software/BeautifulSoup/

---

**Created**: 2026-11-11
**Status**: Ready for Implementation
