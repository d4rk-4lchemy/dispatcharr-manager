# Dispatcharr Manager

Web interface for managing Dispatcharr streams and testing stream quality.

## Screenshots

![Login](screenshots/login.png)
![Dashboard](screenshots/dashboard.png)
![Testing](screenshots/testing.png)
![CleanUp](screenshots/cleanup.png)
![Export](screenshots/export.png)
![Import](screenshots/import.png)
![Statistics](screenshots/stats.png)

## Features

### Manage channels across multiple Dispatcharr instances
You can log into multiple Dispatcharr instances, just add or select one on login screen.

### Test stream quality (resolution, bitrate, black screen, framerate, speed)
You can test your streams assigned to a channel, to see their properties and auto order them based on performance. Test are done in parallel, but only for different providers, for the same provider tests are done sequentially so this tool will use only one stream per M3U account. You can also tailor number of parallel source tests (default: 4) and length of the test per stream (default: 30 seconds).

### Background processing
Close the page, running jobs will still continue in the background.

### Removal of streams not used in any channel
You have too much "junk" streams, that don't fit any channel, but you dread the thought of removing them manually. This tool is for you!

### Export and import of channel-to-stream mapping for specific main provider
Export your mappings for channels from high level provider into a JSON file (also saves in service database), to use it with another source for the same high level provider.

**Example:** You have Weak240p m3u playlist from XYZ source. But XYZ no longer provides Weak240p, now it's ABC, with different URL and username/password combo. You load ABC source into Dispatcharr, export your channel mappings from XYZ, import them from downloaded JSON file or service database and apply to ABC source. Look at the magic happening, when ABC streams are auto-assigned to proper channels (this works only for XC sources and on Channel Name basis, so if you change them, you need to change it in JSON file or regenerate mapping).

### Statistics
See aggregated results from your tests and find out who is your own Provider Champion!

## **THIS WAS AI CODED SO FRIGGIN MUCH!!!**
_WebUI is 99,9% created by AI, almost no braincells were used during development.<br>
Some braincells were used during debugging.<br>
Braincells were used for mockup backend code, then no braincells for refactor so it works on web.<br>
Quite substancial amount of limited number of brancells was used to come up with usefull ideas.<br>
All the braincells went into this README.md._

## Installation

### Requirements
- Python 3.8+
- FFmpeg

### Python Setup

```bash
# Install FFmpeg
sudo apt install ffmpeg  # Ubuntu/Debian
brew install ffmpeg      # macOS
https://www.ffmpeg.org/download.html  #Windows

# Clone and install
git clone https://github.com/d4rk-4lchemy/dispatcharr-manager.git
cd dispatcharr-manager
python -m venv venv
source venv/bin/activate # Linux
.\venv\Scripts\Activate # Windows PowerShell
pip install -r requirements.txt

# Run
python app.py
```

### Docker Setup
```bash
# Build the image
git clone https://github.com/d4rk-4lchemy/dispatcharr-manager.git
cd dispatcharr-manager
docker build -t dispatcharr-manager .

# Run the image
docker run -d \
  -p 9292:9292 \
  -v dispatcharr_data:/app/data \
  --name dispatcharr-manager \
  dispatcharr-manager
```

### Docker Compose
```yaml
services:
  dispatcharr-manager:
    container_name: dispatcharr-manager
    build:
      context: .
      dockerfile: Dockerfile
    ports:
      - "9292:9292"
    restart: unless-stopped
    volumes:
      - ./data:/app/data
```

You will find service at http://localhost:9292
