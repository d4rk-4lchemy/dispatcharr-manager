"""
Stream Quality Checker
Tests and scores IPTV streams based on quality metrics
"""
import asyncio
import subprocess
import re
import time
import os
import tempfile
import random
from typing import List, Dict, Any, Optional, Literal
from urllib.parse import urlparse
from collections import defaultdict
from dataclasses import dataclass, asdict
import logging

logger = logging.getLogger(__name__)

VLC_USER_AGENT = "VLC/3.0.16 LibVLC/3.0.16"

ChannelType = Literal['regular', 'sport']


@dataclass
class StreamTestResult:
    """Results from stream quality test"""
    url: str
    host: str
    status: str
    resolution: Optional[str] = None
    codec: Optional[str] = None
    framerate: Optional[float] = None
    last_speed: Optional[float] = None
    avg_bitrate_kbps: Optional[float] = None
    black_screen: bool = False
    has_stutters: bool = False
    stutter_count: int = 0
    max_stutter_duration: float = 0.0
    dropped_frames: int = 0
    errors: str = "none"
    score: float = 0.0

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary"""
        return asdict(self)


class StreamChecker:
    """
    Tests IPTV stream quality and reliability

    Analyzes streams for:
    - Video quality (resolution, codec, framerate)
    - Streaming performance (speed, bitrate)
    - Issues (black screens, stutters, dropped frames)
    """

    def __init__(self, test_duration: int = 30, concurrency: int = 4):
        """
        Initialize stream checker

        Args:
            test_duration: Duration in seconds to test each stream
            concurrency: Number of hosts to test concurrently
        """
        self.test_duration = test_duration
        self.concurrency = concurrency

    async def test_stream(self, url: str) -> Dict[str, Any]:
        """
        Test a single stream

        Args:
            url: Stream URL to test

        Returns:
            Dictionary with test results
        """
        logger.info(f"Testing stream: {url}")

        info = {
            "url": url,
            "status": "unknown",
            "resolution": None,
            "codec": None,
            "framerate": None,
            "black_screen": False,
            "last_speed": None,
            "errors": None,
            "avg_bitrate_kbps": None,
            "has_stutters": False,
            "stutter_count": 0,
            "max_stutter_duration": 0.0,
            "dropped_frames": 0
        }

        # Create temp file for download
        unique_id = f"{int(time.time() * 1000000)}_{random.randint(10000, 99999)}"
        temp_fd, temp_path = tempfile.mkstemp(suffix=f"_{unique_id}.ts", prefix="stream_test_")
        os.close(temp_fd)

        try:
            # Download and analyze stream
            download_result = await asyncio.to_thread(
                self._download_stream, url, temp_path, self.test_duration
            )

            # Merge download results
            info.update({
                "last_speed": download_result["last_speed"],
                "errors": download_result["errors"],
                "codec": download_result["codec"],
                "resolution": download_result["resolution"],
                "framerate": download_result["framerate"],
                "status": download_result["status"]
            })

            # Calculate bitrate
            if download_result["last_bitrate"] is not None:
                info["avg_bitrate_kbps"] = download_result["last_bitrate"]
            elif os.path.exists(temp_path):
                file_size = os.path.getsize(temp_path)
                if file_size > 0 and download_result["elapsed"] > 0:
                    info["avg_bitrate_kbps"] = round(
                        (file_size * 8) / (download_result["elapsed"] * 1000), 2
                    )

            # Analyze video file if downloaded successfully
            if os.path.exists(temp_path) and os.path.getsize(temp_path) > 0:
                # Check for black screens
                black_result = await asyncio.to_thread(self._check_black_screen, temp_path)
                info["black_screen"] = black_result["black_screen"]

                if black_result["black_screen"]:
                    info["status"] = 'black_screen'

                if black_result["error"]:
                    info["errors"] = self._append_error(info["errors"], black_result["error"])

                # Check for stutters
                stutter_result = await asyncio.to_thread(self._check_stutters, temp_path)
                info.update({
                    "has_stutters": stutter_result["has_stutters"],
                    "stutter_count": stutter_result["stutter_count"],
                    "max_stutter_duration": stutter_result["max_stutter_duration"],
                    "dropped_frames": stutter_result["dropped_frames"]
                })

                if stutter_result["error"]:
                    info["errors"] = self._append_error(info["errors"], stutter_result["error"])

        finally:
            # Cleanup
            try:
                if os.path.exists(temp_path):
                    os.remove(temp_path)
            except Exception as e:
                logger.warning(f"Failed to cleanup temp file: {e}")

        return info

    def _download_stream(self, url: str, output_path: str, duration: int) -> Dict[str, Any]:
        """
        Download stream using ffmpeg and extract metadata

        Args:
            url: Stream URL
            output_path: Path to save downloaded stream
            duration: Duration to download in seconds

        Returns:
            Dictionary with download results and metadata
        """
        cmd = [
            "ffmpeg",
            "-i", url,
            "-c", "copy",
            "-y",
            output_path,
            "-hide_banner",
            "-loglevel", "info",
            "-headers", f"User-Agent: {VLC_USER_AGENT}\r\n",
        ]

        result = {
            "last_speed": None,
            "last_bitrate": None,
            "codec": None,
            "resolution": None,
            "framerate": None,
            "status": "unknown",
            "errors": "none",
            "elapsed": 0
        }

        start_time = time.time()

        try:
            import threading

            proc = subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                bufsize=1,
                stdin=subprocess.DEVNULL
            )

            # Shared data container
            data = {
                "last_speed": None,
                "last_bitrate": None,
                "codec": None,
                "width": None,
                "height": None,
                "framerate": None,
                "status": "unknown",
                "errors": []
            }
            data_lock = threading.Lock()

            def read_stderr():
                """Read and parse ffmpeg stderr output"""
                try:
                    for line in proc.stderr:
                        line = line.strip()
                        if not line:
                            continue

                        with data_lock:
                            # Parse video stream metadata
                            if "Stream #" in line and "Video:" in line:
                                # Extract codec
                                m_codec = re.search(r"Video:\s*(\w+)", line)
                                if m_codec and not data["codec"]:
                                    data["codec"] = m_codec.group(1)

                                # Extract resolution
                                m_res = re.search(r"(\d{3,5})x(\d{3,5})", line)
                                if m_res and not data["width"]:
                                    data["width"] = int(m_res.group(1))
                                    data["height"] = int(m_res.group(2))

                                # Extract framerate
                                m_fps = re.search(r"(\d+(?:\.\d+)?)\s*fps", line)
                                if m_fps and not data["framerate"]:
                                    data["framerate"] = float(m_fps.group(1))

                                data["status"] = "ok"

                            # Parse speed
                            m_speed = re.search(r"speed=([\d\.]+)x", line)
                            if m_speed:
                                try:
                                    data["last_speed"] = float(m_speed.group(1))
                                except ValueError:
                                    pass

                            # Parse bitrate
                            m_bitrate = re.search(r"bitrate=\s*([\d\.]+)kbits/s", line)
                            if m_bitrate:
                                try:
                                    data["last_bitrate"] = float(m_bitrate.group(1))
                                except ValueError:
                                    pass

                            # Capture errors (skip progress lines)
                            if not re.search(r"^frame=.*(fps=|q=|size=|time=|bitrate=|speed=)", line):
                                if re.search(
                                    r"\b(error|failed|invalid|cannot|404|403|503|"
                                    r"connection\s+refused|timeout|timed\s+out)\b",
                                    line,
                                    re.IGNORECASE
                                ):
                                    if not re.search(r"Stream #\d+:\d+", line):
                                        data["errors"].append(line)
                except Exception as e:
                    logger.error(f"Error reading stderr: {e}")

            # Random initial delay
            time.sleep(random.uniform(1.2, 2.8))

            # Start stderr reader thread
            stderr_thread = threading.Thread(target=read_stderr, daemon=True)
            stderr_thread.start()

            # Wait for specified duration
            time.sleep(duration)

            # Get final values
            with data_lock:
                result["last_speed"] = round(data["last_speed"], 2) if data["last_speed"] else None
                result["last_bitrate"] = round(data["last_bitrate"], 2) if data["last_bitrate"] else None
                result["codec"] = data["codec"]
                result["resolution"] = f"{data['width']}x{data['height']}" if data['width'] and data['height'] else None
                result["framerate"] = round(data["framerate"], 2) if data["framerate"] else None
                result["status"] = data["status"]
                result["errors"] = "\n".join(data["errors"]) if data["errors"] else "none"

            # Terminate process
            proc.terminate()
            try:
                proc.wait(timeout=2)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()

        except Exception as e:
            logger.error(f"Error downloading stream: {e}")
            result["errors"] = str(e)
            try:
                proc.kill()
            except:
                pass

        result["elapsed"] = time.time() - start_time
        return result

    def _check_black_screen(self, video_path: str) -> Dict[str, Any]:
        """
        Check video for black screens

        Args:
            video_path: Path to video file

        Returns:
            Dictionary with black screen detection results
        """
        cmd = [
            "ffmpeg",
            "-i", video_path,
            "-vf", "blackdetect=d=5:pic_th=0.98",
            "-f", "null",
            "-",
            "-hide_banner",
            "-loglevel", "info"
        ]

        result = {"black_screen": False, "error": None}

        try:
            proc = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=30,
                stdin=subprocess.DEVNULL
            )

            if "blackdetect" in proc.stderr:
                result["black_screen"] = True

        except subprocess.TimeoutExpired:
            result["error"] = "Black screen check timeout"
        except Exception as e:
            result["error"] = f"Black screen check error: {e}"

        return result

    def _check_stutters(self, video_path: str) -> Dict[str, Any]:
        """
        Check video for stutters and frame drops

        Args:
            video_path: Path to video file

        Returns:
            Dictionary with stutter detection results
        """
        cmd = [
            "ffprobe",
            "-v", "error",
            "-select_streams", "v:0",
            "-show_entries", "frame=pkt_pts_time,pict_type",
            "-print_format", "csv=print_section=0",
            video_path
        ]

        result = {
            "has_stutters": False,
            "stutter_count": 0,
            "max_stutter_duration": 0.0,
            "dropped_frames": 0,
            "error": None
        }

        try:
            proc = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=30,
                stdin=subprocess.DEVNULL
            )

            if proc.returncode != 0:
                result["error"] = "Failed to analyze frames"
                return result

            # Parse timestamps
            timestamps = []
            for line in proc.stdout.strip().split('\n'):
                if line:
                    parts = line.split(',')
                    if len(parts) >= 1 and parts[0]:
                        try:
                            timestamps.append(float(parts[0]))
                        except ValueError:
                            pass

            if len(timestamps) < 2:
                result["error"] = "Not enough frames to analyze"
                return result

            # Calculate intervals and detect stutters
            intervals = [timestamps[i] - timestamps[i-1] for i in range(1, len(timestamps))]
            median_interval = sorted(intervals)[len(intervals) // 2]
            stutter_threshold = median_interval * 2.5

            stutters = []
            dropped = 0

            for interval in intervals:
                if interval > stutter_threshold:
                    stutters.append(interval)
                    expected_frames = round(interval / median_interval)
                    if expected_frames > 1:
                        dropped += (expected_frames - 1)

            if stutters:
                result["has_stutters"] = True
                result["stutter_count"] = len(stutters)
                result["max_stutter_duration"] = round(max(stutters), 3)
                result["dropped_frames"] = dropped

        except subprocess.TimeoutExpired:
            result["error"] = "Stutter check timeout"
        except Exception as e:
            result["error"] = f"Stutter check error: {e}"

        return result

    @staticmethod
    def _append_error(existing_errors: str, new_error: str) -> str:
        """Append new error to existing errors"""
        if existing_errors == "none":
            return new_error
        return f"{existing_errors}\n{new_error}"

    async def test_multiple_streams(
        self,
        urls: List[str],
        channel_type: ChannelType = 'regular',
        progress_callback = None,
        stop_check = None
    ) -> List[StreamTestResult]:
        """
        Test multiple streams concurrently

        Args:
            urls: List of stream URLs to test
            channel_type: Type of channel ('regular' or 'sport')
            progress_callback: Optional callback for progress updates
            stop_check: Optional function that returns True if should stop

        Returns:
            List of StreamTestResult objects
        """
        # Group URLs by host
        hosts = defaultdict(list)
        for url in urls:
            host = urlparse(url).hostname or "unknown"
            hosts[host].append(url)

        logger.info(f"Testing {len(urls)} streams across {len(hosts)} hosts")

        # Process hosts concurrently
        sem = asyncio.Semaphore(self.concurrency)

        async def process_host(host: str, host_urls: List[str]) -> List[StreamTestResult]:
            async with sem:
                results = []
                for i, url in enumerate(host_urls, 1):
                    # Check if we should stop before testing this stream
                    if stop_check:
                        should_stop_now = stop_check()
                        logger.info(f"[{host}] Stream {i}/{len(host_urls)} - Stop check result: {should_stop_now}")
                        if should_stop_now:
                            logger.info(f"[{host}] Stop requested, skipping remaining streams")
                            if progress_callback:
                                progress_callback(f"[{host}] ⛔ Stop requested, skipping remaining streams")
                            break

                    if progress_callback:
                        progress_callback(f"[{host}] Testing stream {i}/{len(host_urls)}")

                    test_result = await self.test_stream(url)
                    test_result["host"] = host
                    test_result["score"] = self.calculate_score(
                        test_result['status'],
                        test_result['resolution'],
                        test_result['framerate'],
                        test_result['last_speed'],
                        test_result['avg_bitrate_kbps'],
                        test_result['has_stutters'],
                        channel_type
                    )

                    result_obj = StreamTestResult(**test_result)
                    results.append(result_obj)

                    # Log result
                    status_parts = [
                        f"status={result_obj.status}",
                        f"res={result_obj.resolution}",
                        f"codec={result_obj.codec}",
                        f"fps={result_obj.framerate}",
                        f"speed={result_obj.last_speed}",
                        f"bitrate={result_obj.avg_bitrate_kbps}kbps",
                        f"score={result_obj.score}"
                    ]

                    if result_obj.has_stutters:
                        status_parts.append(
                            f"⚠️ STUTTERS: {result_obj.stutter_count} "
                            f"(max {result_obj.max_stutter_duration}s, "
                            f"{result_obj.dropped_frames} dropped)"
                        )

                    if result_obj.black_screen:
                        status_parts.append("⚠️ BLACK SCREEN")

                    logger.info(f"[{host}] {url} → {' '.join(status_parts)}")

                    if progress_callback:
                        progress_callback(f"[{host}] {url} → {' '.join(status_parts)}")

                return results

        # Process all hosts
        results_per_host = await asyncio.gather(
            *[process_host(h, u) for h, u in hosts.items()]
        )

        # Flatten results
        all_results = []
        for host_results in results_per_host:
            all_results.extend(host_results)

        return all_results

    @staticmethod
    def calculate_score(
        status: str,
        resolution: Optional[str],
        fps: Optional[float],
        speed: Optional[float],
        bitrate: Optional[float],
        has_stutters: Optional[bool],
        channel_type: ChannelType = 'regular'
    ) -> float:
        """
        Calculate quality score for stream

        Args:
            status: Stream status
            resolution: Video resolution
            fps: Frames per second
            speed: Download speed multiplier
            bitrate: Average bitrate in kbps
            channel_type: Type of channel

        Returns:
            Quality score (higher is better)
        """
        """
            Calculate stream quality score (0-100 scale)
            Returns 0 for failed streams
            """
        if status != 'ok' or not resolution or not fps or not speed or not bitrate:
            return 0

        # Base scores (0-100 scale)
        score = 0

        # 1. Resolution Score (0-25 points)
        res_map = {
            "3840x2160": 25,
            "1920x1080": 20,
            "1280x720": 15,
            "1024x576": 10,
            "960x540": 8
        }
        score += res_map.get(resolution, 5)

        # 2. FPS Score (0-20 points)
        if channel_type == 'sport':
            # Sports heavily reward high FPS
            if fps >= 50:
                score += 20
            elif fps >= 30:
                score += 10
            else:
                score += 5
        else:
            # Regular channels: 25+ fps is fine
            if fps >= 50:
                score += 20
            elif fps >= 25:
                score += 15
            else:
                score += 5

        # 3. Bitrate Score (0-25 points) - adjusted for resolution
        expected_bitrate = {
            "3840x2160": 15000,  # 4K
            "1920x1080": 5000,  # 1080p
            "1280x720": 3000,  # 720p
            "1024x576": 2000,  # SD+
            "960x540": 1500  # SD
        }
        expected = expected_bitrate.get(resolution, 2000)
        bitrate_ratio = min(bitrate / expected, 2.0)  # Cap at 2x expected
        score += bitrate_ratio * 12.5

        # 4. Speed/Stability Score (0-20 points)
        if speed >= 1.5:
            score += 20  # Excellent buffering
        elif speed >= 1.0:
            score += 15  # Good
        elif speed >= 0.9:
            score += 10  # Acceptable
        else:
            score += 5  # Slow

        # 5. No stuttering bonus (0-10 points)
        if not has_stutters:
            score += 10

        return round(score, 3)


def check_streams(
    urls: List[str],
    concurrency: int = 4,
    channel_type: ChannelType = 'regular',
    test_duration: int = 30
) -> List[Dict[str, Any]]:
    """
    Convenience function to check streams

    Args:
        urls: List of stream URLs or path to file with URLs
        concurrency: Number of concurrent host tests
        channel_type: Type of channel
        test_duration: Duration to test each stream

    Returns:
        List of test results as dictionaries
    """
    # Handle file path
    if isinstance(urls, str) and os.path.isfile(urls):
        with open(urls, 'r', encoding='utf-8') as f:
            urls = [line.strip() for line in f if line.strip() and not line.startswith('#')]

    checker = StreamChecker(test_duration=test_duration, concurrency=concurrency)
    results = asyncio.run(checker.test_multiple_streams(urls, channel_type))

    return [r.to_dict() for r in results]
