"""
Dispatcharr Management Service
High-level operations for managing Dispatcharr channels and streams
"""
import asyncio
from typing import List, Dict, Any, Optional, Callable
import logging
import random
import time
from urllib.parse import urlparse
from collections import Counter

from dispatcharr_client import DispatcharrClient, DispatcharrConfig
from stream_checker import StreamChecker, StreamTestResult
from test_history import TestHistoryDB

logger = logging.getLogger(__name__)

DEFAULT_TEST_SETTINGS = {
    "concurrency": 4,
    "test_duration": 30
}


class DispatcharrService:
    def __init__(self, client: Optional[DispatcharrClient] = None, db_path: str = None):
        self.client = client or DispatcharrClient()
        self.stream_checker = StreamChecker()
        self.test_db = TestHistoryDB(db_path) if db_path else TestHistoryDB()
        self.current_session_id = None

    def apply_test_settings(self, log: bool = True) -> Dict[str, int]:
        """
        Load saved test settings (or defaults) and apply them to the stream checker.

        Args:
            log: Whether to log the applied settings

        Returns:
            Dictionary with concurrency and test_duration that were applied
        """
        uri = self.dispatcharr_uri
        settings = self.test_db.load_settings(uri) if uri else None
        if not settings:
            settings = DEFAULT_TEST_SETTINGS.copy()

        self.stream_checker.concurrency = settings["concurrency"]
        self.stream_checker.test_duration = settings["test_duration"]

        if log:
            logger.info(
                "Using test settings: concurrency=%s, test_duration=%ss",
                settings["concurrency"],
                settings["test_duration"]
            )

        return settings

    def _extract_stream_account_id(self, stream: Dict[str, Any]) -> Optional[int]:
        """
        Attempt to resolve the Dispatcharr M3U account ID for a stream.
        """
        if not stream:
            return None

        account = stream.get('m3u_account')
        if isinstance(account, dict):
            return account.get('id')
        if isinstance(account, int):
            return account

        # Some payloads may expose the ID in a different field
        if isinstance(stream.get('account_id'), int):
            return stream.get('account_id')

        nested = stream.get('account') or stream.get('source')
        if isinstance(nested, dict):
            return nested.get('id')

        return None

    def authenticate(self, username: str, password: str, uri: str = None) -> Dict[str, str]:
        """
        Authenticate with Dispatcharr

        Args:
            username: Username
            password: Password
            uri: Optional custom Dispatcharr URI

        Returns:
            Dictionary with access and refresh tokens if successful
        """
        if uri:
            self.client.config.uri = uri

        return self.client.authenticate(username, password)

    def refresh_token(self, refresh_token: str) -> str:
        """
        Refresh access token using refresh token

        Args:
            refresh_token: The refresh token

        Returns:
            New access token
        """
        return self.client.refresh_token(refresh_token)

    @property
    def is_authenticated(self) -> bool:
        """Check if service is authenticated"""
        return self.client.is_authenticated

    @property
    def dispatcharr_uri(self) -> str:
        """Get current Dispatcharr URI"""
        return self.client.config.uri

    def authenticate_with_refresh(self, refresh_token: str, uri: str) -> bool:
        """
        Restore authenticated Dispatcharr client using refresh token.
        """
        if not refresh_token or not uri:
            raise RuntimeError("Missing refresh token or URI")

        try:
            self.client.config.uri = uri

            # Always refresh access token
            new_access = self.client.refresh_token(refresh_token)

            # Always force authenticate client with token
            self.client.update_access_token(new_access)

            logger.info("Service restored using refresh token.")
            return True

        except Exception as e:
            logger.error(f"Failed to restore session: {e}")
            raise RuntimeError(f"Failed to restore: {e}")


    def get_channels(self) -> List[Dict[str, Any]]:
        """Get all channels"""
        return self.client.get_channels()

    def get_channels_with_test_history(self) -> List[Dict[str, Any]]:
        """
        Get all channels with their last test date

        Returns:
            List of channels with test_history field added
        """
        channels = self.get_channels()
        test_history = self.test_db.get_all_channels_last_test(self.dispatcharr_uri)

        # Add test history to each channel
        for channel in channels:
            channel_id = channel.get('id')
            if channel_id in test_history:
                channel['test_history'] = test_history[channel_id]
            else:
                channel['test_history'] = None

        return channels

    async def test_channel_streams(
        self,
        channel_name: str,
        progress_callback: Optional[Callable[[str], None]] = None,
        stop_check: Optional[Callable[[], bool]] = None,
        save_to_db: bool = True
    ) -> Optional[Dict[str, Any]]:
        """
        Test all streams for a channel

        Args:
            channel_name: Name of channel to test
            progress_callback: Optional callback for progress updates
            stop_check: Optional function that returns True if should stop
            save_to_db: Whether to save results to database

        Returns:
            Channel data with test results, or None if channel not found
        """
        # Ensure stream checker reflects the latest saved settings for this Dispatcharr instance
        self.apply_test_settings(log=False)

        time_sleep_list = [0.4, 0.6, 0.8, 1, 1.2, 1.4, 1.6, 1.8]
        time.sleep(random.choice(time_sleep_list))
        # Find channel
        channel = self.client.find_channel(channel_name=channel_name)
        if not channel:
            logger.error(f"Channel not found: {channel_name}")
            if progress_callback:
                progress_callback(f"⛔ Channel not found: {channel_name}")
            return None

        logger.info(f"Testing streams for channel: {channel.get('name')}")
        if progress_callback:
            progress_callback(f"🧪 Testing streams for: {channel.get('name')}")

        # Extract stream URLs
        streams = channel.get('streams', [])
        if not streams:
            logger.warning(f"No streams found for channel: {channel_name}")
            if progress_callback:
                progress_callback(f"⛔ No streams found for channel: {channel_name}")
            return channel

        stream_urls = [stream.get('url') for stream in streams if stream.get('url')]

        if not stream_urls:
            logger.warning(f"No valid stream URLs for channel: {channel_name}")
            if progress_callback:
                progress_callback(f"⛔ No valid stream URLs for channel: {channel_name}")
            return channel

        # Test streams
        logger.info(f"Testing {len(stream_urls)} streams...")
        if progress_callback:
            progress_callback(f"🧪 Testing {len(stream_urls)} streams...")

        test_results = await self.stream_checker.test_multiple_streams(
            stream_urls,
            progress_callback=progress_callback,
            stop_check=stop_check
        )

        # Attach test results to streams and add stream IDs
        results_with_stream_id = []
        for stream in streams:
            stream_url = stream.get('url')
            result = next(
                (r for r in test_results if r.url == stream_url),
                None
            )
            if result:
                result_dict = result.to_dict()
                result_dict['stream_id'] = stream.get('id')  # Add stream ID
                result_dict['m3u_account_id'] = self._extract_stream_account_id(stream)
                stream['test_results'] = result_dict
                results_with_stream_id.append(result_dict)

        # Save to database if requested
        if save_to_db and results_with_stream_id:
            try:
                # Ensure we have a session
                if not self.current_session_id:
                    self.current_session_id = self.test_db.start_test_session(
                        self.dispatcharr_uri,
                        notes="Stream testing session"
                    )

                # Save channel test results
                self.test_db.save_channel_test(
                    self.current_session_id,
                    self.dispatcharr_uri,
                    channel,
                    results_with_stream_id
                )
                logger.info(f"Saved test results to database for channel: {channel_name}")
            except Exception as e:
                logger.error(f"Failed to save test results to database: {e}")

        if progress_callback:
            progress_callback(f"✅ Testing complete for: {channel.get('name')}")

        return channel

    async def reorder_channel_streams(
        self,
        channel_name: str,
        progress_callback: Optional[Callable[[str], None]] = None,
        stop_check: Optional[Callable[[], bool]] = None,
        save_to_db: bool = True
    ) -> Optional[Dict[str, Any]]:
        """
        Test and reorder channel streams based on quality scores

        Args:
            channel_name: Name of channel to reorder
            progress_callback: Optional callback for progress updates
            stop_check: Optional function that returns True if should stop
            save_to_db: Whether to save results to database

        Returns:
            Updated channel data, or None if failed
        """
        # Test streams
        channel = await self.test_channel_streams(
            channel_name,
            progress_callback,
            stop_check,
            save_to_db
        )

        if not channel:
            return None

        streams = channel.get('streams', [])
        if not streams:
            logger.warning(f"No streams to reorder for: {channel_name}")
            if progress_callback:
                progress_callback(f"⛔ No streams to reorder for: {channel_name}")
            return channel

        # Sort streams by score (highest first)
        sorted_streams = sorted(
            streams,
            key=lambda x: x.get('test_results', {}).get('score', 0),
            reverse=True
        )

        # Log new order
        logger.info(f"New stream order for {channel_name}:")
        if progress_callback:
            progress_callback(f"\n📊 New stream order for {channel_name}:")

        for i, stream in enumerate(sorted_streams, 1):
            test_results = stream.get('test_results', {})
            score = test_results.get('score', 0)
            host = test_results.get('host', 'unknown')
            name = stream.get('name', 'Unknown')

            log_msg = f"  {i}. Score: {score:.2f} | Host: {host} | Stream: {name}"
            logger.info(log_msg)
            if progress_callback:
                progress_callback(log_msg)

        # Update channel with new stream order
        ordered_stream_ids = [stream.get('id') for stream in sorted_streams]
        payload = {
            'id': channel.get('id'),
            'streams': ordered_stream_ids
        }

        logger.info(f"Updating channel stream order...")
        if progress_callback:
            progress_callback(f"\n🔌 Updating channel stream order...")

        try:
            updated_channel = self.client.update_channel(
                channel.get('id'),
                payload
            )

            logger.info(f"✅ Successfully reordered streams for: {channel_name}")
            if progress_callback:
                progress_callback(f"✅ Successfully reordered streams for: {channel_name}\n")

            return updated_channel

        except Exception as e:
            logger.error(f"Failed to update channel: {e}")
            if progress_callback:
                progress_callback(f"❌ Failed to update channel: {e}")
            return None

    async def reorder_multiple_channels(
        self,
        channel_names: List[str],
        progress_callback: Optional[Callable[[str], None]] = None,
        save_to_db: bool = True
    ) -> Dict[str, bool]:
        """
        Reorder streams for multiple channels sequentially

        Args:
            channel_names: List of channel names to process
            progress_callback: Optional callback for progress updates
            save_to_db: Whether to save results to database

        Returns:
            Dictionary mapping channel names to success status
        """
        # Start a new test session for this batch
        if save_to_db:
            self.current_session_id = self.test_db.start_test_session(
                self.dispatcharr_uri,
                notes=f"Batch processing {len(channel_names)} channels"
            )

        settings = self.apply_test_settings()
        if progress_callback:
            progress_callback(
                f"Using test settings - concurrency: {settings['concurrency']}, "
                f"test duration: {settings['test_duration']}s"
            )

        results = {}

        try:
            for i, channel_name in enumerate(channel_names, 1):
                self.authenticate_with_refresh(self.client.config.refresh_token, self.dispatcharr_uri)
                logger.info(f"Processing channel {i}/{len(channel_names)}: {channel_name}")
                if progress_callback:
                    progress_callback(f"\n{'='*60}")
                    progress_callback(f"Processing channel {i}/{len(channel_names)}: {channel_name}")
                    progress_callback(f"{'='*60}\n")

                try:
                    result = await self.reorder_channel_streams(
                        channel_name,
                        progress_callback,
                        save_to_db=save_to_db
                    )
                    results[channel_name] = result is not None
                except Exception as e:
                    logger.error(f"Error processing {channel_name}: {e}")
                    if progress_callback:
                        progress_callback(f"❌ Error processing {channel_name}: {e}")
                    results[channel_name] = False

            # Summary
            successful = sum(1 for v in results.values() if v)
            logger.info(f"Completed: {successful}/{len(channel_names)} channels successful")
            if progress_callback:
                progress_callback(f"\n{'='*60}")
                progress_callback(f"📊 Summary: {successful}/{len(channel_names)} channels processed successfully")
                progress_callback(f"{'='*60}\n")

        finally:
            # Complete the test session
            if save_to_db and self.current_session_id:
                self.test_db.complete_test_session(
                    self.current_session_id,
                    status='completed' if all(results.values()) else 'partial'
                )
                self.current_session_id = None

        return results

    def get_unused_streams_info(self) -> Dict[str, Any]:
        """
        Get information about unused streams without removing them

        Returns:
            Dictionary with statistics about unused streams
        """
        logger.info("Getting unused streams information")

        # Refresh data to ensure we have latest state
        self.client.refresh_all_data()

        # Get unused streams info
        info = self.client.get_unused_streams_info()

        logger.info(f"Found {info['unused_count']} unused streams")

        return info

    def remove_unused_streams(
        self,
        unused_stream_ids: List[int],
        progress_callback: Optional[Callable[[str], None]] = None
    ) -> Dict[str, Any]:
        """
        Remove specific unused streams (not assigned to any channel)

        Args:
            unused_stream_ids: List of stream IDs to remove
            progress_callback: Optional callback for progress updates

        Returns:
            Dictionary with removal statistics
        """
        logger.info(f"Starting removal of {len(unused_stream_ids)} unused streams")
        if progress_callback:
            progress_callback("🚀 Starting unused stream removal process...")

        try:
            # Remove unused streams
            result = self.client.remove_unused_streams(unused_stream_ids)

            # Log results
            removed_count = result.get('removed_count', 0)
            assigned_count = result.get('assigned_streams', 0)
            total_before = result.get('total_streams', 0)

            logger.info(f"Removed {removed_count} unused streams")

            if progress_callback:
                progress_callback(f"\n{'='*60}")
                progress_callback(f"✅ Cleanup Complete!")
                progress_callback(f"{'='*60}")
                progress_callback(f"📊 Statistics:")
                progress_callback(f"   • Total streams before: {total_before}")
                progress_callback(f"   • Streams assigned to channels: {assigned_count}")
                progress_callback(f"   • Unused streams removed: {removed_count}")
                progress_callback(f"   • Remaining streams: {total_before - removed_count}")
                progress_callback(f"{'='*60}\n")

            return result

        except Exception as e:
            logger.error(f"Error removing unused streams: {e}")
            if progress_callback:
                progress_callback(f"❌ Error removing unused streams: {e}")
            raise

    def get_channel_test_history(self, channel_id: int, limit: int = 10) -> List[Dict[str, Any]]:
        """
        Get test history for a specific channel

        Args:
            channel_id: Channel ID
            limit: Maximum number of records

        Returns:
            List of test records
        """
        return self.test_db.get_channel_test_history(
            self.dispatcharr_uri,
            channel_id,
            limit
        )

    def get_stream_test_history(self, stream_url: str, limit: int = 10) -> List[Dict[str, Any]]:
        """
        Get test history for a specific stream URL

        Args:
            stream_url: Stream URL
            limit: Maximum number of records

        Returns:
            List of test records
        """
        return self.test_db.get_stream_test_history(
            self.dispatcharr_uri,
            stream_url,
            limit
        )

    def get_test_statistics(self) -> Dict[str, Any]:
        """
        Get overall test statistics

        Returns:
            Statistics dictionary
        """
        return self.test_db.get_statistics(self.dispatcharr_uri)

    def get_recent_test_sessions(self, limit: int = 10) -> List[Dict[str, Any]]:
        """
        Get recent test sessions

        Args:
            limit: Maximum number of sessions

        Returns:
            List of session records
        """
        return self.test_db.get_recent_sessions(self.dispatcharr_uri, limit)

    def get_latest_host_statistics(self) -> Optional[Dict[str, Any]]:
        """
        Get per-host statistics using the most recent results per stream

        Returns:
            Dictionary containing session info and host statistics or None if unavailable
        """
        account_id_map: Dict[int, str] = {}
        stream_account_map: Dict[str, int] = {}
        host_account_lookup: Dict[str, int] = {}
        try:
            accounts = self.client._cache.get('accounts') or self.client.get_accounts()
            for account in accounts or []:
                account_id = account.get('id')
                name = account.get('name') or (f"Account {account_id}" if account_id is not None else None)
                if account_id is not None and name:
                    account_id_map[account_id] = name
                server_url = account.get('server_url', '')
                if server_url:
                    try:
                        parsed = urlparse(server_url)
                        if parsed.hostname:
                            host_account_lookup[parsed.hostname.lower()] = account_id
                    except Exception:
                        pass
        except Exception as exc:
            logger.warning(f"Unable to load accounts for host statistics: {exc}")

        try:
            streams = self.client._cache.get('streams') or self.client.get_streams()
            for stream in streams or []:
                url = stream.get('url')
                if not url:
                    continue
                account_info = stream.get('m3u_account')
                account_id = None
                if isinstance(account_info, dict):
                    account_id = account_info.get('id')
                elif isinstance(account_info, int):
                    account_id = account_info
                if account_id is not None:
                    stream_account_map[url] = account_id
        except Exception as exc:
            logger.warning(f"Unable to load streams for host statistics: {exc}")

        latest_data = self.test_db.get_latest_stream_statistics(
            self.dispatcharr_uri,
            stream_account_map
        )
        if not latest_data:
            return None

        host_stats = latest_data.get('hosts', [])

        def normalize_host(value: Optional[str]) -> Optional[str]:
            if not value:
                return None
            value = value.lower()
            if ':' in value:
                value = value.split(':', 1)[0]
            return value

        combined: Dict[Any, Dict[str, Any]] = {}
        for stat in host_stats:
            raw_host = stat.get('host')
            host = normalize_host(raw_host)
            account_id = stat.get('account_id')

            # Attribute host-only entries to an account when we can infer it from server URL
            if account_id is None and host:
                mapped_account = host_account_lookup.get(host)
                if mapped_account is not None:
                    account_id = mapped_account
                    stat['account_id'] = mapped_account

            key = ('account', account_id) if account_id is not None else ('host', host or 'unknown')
            existing = combined.get(key)

            if not existing:
                combined[key] = {
                    'account_id': account_id,
                    'account_name': account_id_map.get(account_id) if account_id is not None else None,
                    'stream_count': 0,
                    'broken_streams': 0,
                    'score_total': 0.0,
                    'score_weight': 0,
                    'bitrate_total': 0.0,
                    'bitrate_weight': 0,
                    'speed_total': 0.0,
                    'speed_weight': 0,
                    'low_total': 0.0,
                    'low_weight': 0,
                    'framerate_counter': Counter(),
                    'host_counter': Counter()
                }
                existing = combined[key]

            stream_count = stat.get('stream_count') or 0
            broken_streams = stat.get('broken_streams') or 0

            existing['stream_count'] += stream_count
            existing['broken_streams'] += broken_streams

            if host:
                existing['host_counter'][host] += max(stream_count, 1)
            elif raw_host:
                existing['host_counter'][normalize_host(raw_host) or raw_host] += max(stream_count, 1)

            if stat.get('most_common_framerate') is not None:
                fr_val = stat.get('most_common_framerate')
                existing['framerate_counter'][fr_val] += max(stream_count, 1)

            if stat.get('avg_score') is not None and stream_count:
                existing['score_total'] += (stat['avg_score'] * stream_count)
                existing['score_weight'] += stream_count

            if stat.get('avg_bitrate_kbps') is not None and stream_count:
                existing['bitrate_total'] += (stat['avg_bitrate_kbps'] * stream_count)
                existing['bitrate_weight'] += stream_count

            if stat.get('avg_speed') is not None and stream_count:
                existing['speed_total'] += (stat['avg_speed'] * stream_count)
                existing['speed_weight'] += stream_count

            if stat.get('one_percent_low_speed') is not None and stream_count:
                existing['low_total'] += (stat['one_percent_low_speed'] * stream_count)
                existing['low_weight'] += stream_count

        enriched_stats = []
        for entry in combined.values():
            stream_count = entry['stream_count']
            broken_streams = entry['broken_streams']

            host_value = None
            if entry['host_counter']:
                host_value = entry['host_counter'].most_common(1)[0][0]

            framerate_value = None
            if entry['framerate_counter']:
                framerate_value = entry['framerate_counter'].most_common(1)[0][0]

            enriched_stats.append({
                'account_id': entry['account_id'],
                'account_name': entry['account_name'],
                'host': host_value or entry['account_name'] or 'Unknown host',
                'stream_count': stream_count,
                'broken_streams': broken_streams,
                'failure_rate': round((broken_streams / stream_count) * 100, 2) if stream_count else None,
                'avg_score': (entry['score_total'] / entry['score_weight']) if entry['score_weight'] else None,
                'avg_bitrate_kbps': (entry['bitrate_total'] / entry['bitrate_weight']) if entry['bitrate_weight'] else None,
                'avg_speed': (entry['speed_total'] / entry['speed_weight']) if entry['speed_weight'] else None,
                'one_percent_low_speed': (entry['low_total'] / entry['low_weight']) if entry['low_weight'] else None,
                'most_common_framerate': framerate_value
            })

        return {
            'summary': {
                'last_tested_at': latest_data.get('last_tested_at'),
                'channel_count': latest_data.get('channel_count', 0),
                'stream_count': latest_data.get('stream_count', 0)
            },
            'hosts': enriched_stats
        }

    def delete_host_statistics(
        self,
        account_id: Optional[int] = None,
        host: Optional[str] = None
    ) -> Dict[str, int]:
        """
        Delete stored statistics for a specific account or host.

        Args:
            account_id: Account ID to clear
            host: Hostname to clear (used when account_id is unavailable)

        Returns:
            Dictionary with deletion counts
        """
        if account_id is None and not host:
            raise ValueError("Account ID or host must be provided")

        return self.test_db.delete_host_history(
            self.dispatcharr_uri,
            account_id=account_id,
            host=host
        )

    def generate_stream_mapping(self, account_id: int) -> Optional[Dict[str, Any]]:
        """
        Generate stream mapping for an account by analyzing channel streams

        Args:
            account_id: Account ID to generate mappings for

        Returns:
            Dictionary with account name and mappings, or None if account not found
        """
        # Get account info
        accounts = self.client._cache.get('accounts') or self.client.get_accounts()
        account = next((acc for acc in accounts if acc.get('id') == account_id), None)

        if not account:
            logger.error(f"Account {account_id} not found")
            return None

        account_name = account.get('name', f'Account {account_id}')
        server_url = account.get('server_url', '')

        if not server_url:
            logger.error(f"Account {account_name} has no server URL")
            return None

        # Extract host from server URL
        parsed = urlparse(server_url)
        account_host = parsed.hostname

        logger.info(f"Generating stream mapping for account '{account_name}' (host: {account_host})")

        # Get all channels
        channels = self.client._cache.get('channels') or self.client.get_channels()

        mappings = []

        for channel in channels:
            channel_name = channel.get('name')
            streams = channel.get('streams', [])

            if not streams:
                continue

            # Find streams matching this account's host
            matching_streams = []

            for stream in streams:
                stream_url = stream.get('url', '')
                if not stream_url:
                    continue

                # Parse stream URL
                stream_parsed = urlparse(stream_url)
                stream_host = stream_parsed.hostname

                # Check if stream belongs to this account
                if stream_host == account_host:
                    # Extract the last part of the path (e.g., "2137.ts")
                    path_parts = stream_parsed.path.strip('/').split('/')
                    if path_parts:
                        stream_identifier = path_parts[-1]
                        # Only include if it looks like a valid identifier
                        if stream_identifier:
                            matching_streams.append(stream_identifier)

            # Add channel mapping if it has streams from this account
            if matching_streams:
                mappings.append({
                    "channel_name": channel_name,
                    "streams": matching_streams
                })

        logger.info(
            f"Generated mapping for '{account_name}': "
            f"{len(mappings)} channels, "
            f"{sum(len(m['streams']) for m in mappings)} streams"
        )

        return {
            "service": account_name,
            "account_id": account_id,
            "mappings": mappings
        }

    def save_stream_mapping(self, account_id: int) -> Optional[Dict[str, Any]]:
        """
        Generate and save stream mapping for an account

        Args:
            account_id: Account ID

        Returns:
            Generated mapping data or None if failed
        """
        mapping_data = self.generate_stream_mapping(account_id)

        if not mapping_data:
            return None

        # Save to database
        self.test_db.save_stream_mapping(
            self.dispatcharr_uri,
            account_id,
            mapping_data['service'],
            mapping_data['mappings']
        )

        logger.info(f"Saved stream mapping for account {mapping_data['service']}")

        return mapping_data

    def get_stream_mapping(self, account_id: int) -> Optional[Dict[str, Any]]:
        """
        Get saved stream mapping for an account

        Args:
            account_id: Account ID

        Returns:
            Mapping data or None
        """
        mapping = self.test_db.get_stream_mapping(self.dispatcharr_uri, account_id)

        if mapping:
            # Convert to export format
            return {
                "service": mapping['account_name'],
                "account_id": mapping['account_id'],
                "mappings": mapping['mappings']
            }

        return None

    def get_all_stream_mappings(self) -> List[Dict[str, Any]]:
        """
        Get all saved stream mappings

        Returns:
            List of mapping data
        """
        mappings = self.test_db.get_all_stream_mappings(self.dispatcharr_uri)

        result = []
        for m in mappings:
            # Calculate counts from mappings
            channel_count = len(m['mappings'])
            stream_count = sum(len(mapping['streams']) for mapping in m['mappings'])
            
            result.append({
                "service": m['account_name'],
                "account_id": m['account_id'],
                "mappings": m['mappings'],
                "created_at": m['created_at'],
                "updated_at": m['updated_at'],
                "channel_count": channel_count,
                "stream_count": stream_count
            })
        
        return result

    def import_stream_mapping(
        self,
        mapping_data: Dict[str, Any],
        target_account_id: int,
        progress_callback: Optional[Callable[[str], None]] = None
    ) -> Dict[str, Any]:
        """
        Import stream mapping to a target account

        Args:
            mapping_data: Mapping data with format {"service": "...", "mappings": [...]}
            target_account_id: Target XC account ID to import streams from
            progress_callback: Optional callback for progress updates

        Returns:
            Dictionary with import statistics
        """
        # Get target account details
        self.client.refresh_all_data()
        accounts = self.client._cache.get('accounts') or self.client.get_accounts()
        target_account = next((acc for acc in accounts if acc.get('id') == target_account_id), None)

        if not target_account:
            raise ValueError(f"Target account {target_account_id} not found")

        if target_account.get('account_type') != 'XC':
            raise ValueError(f"Account {target_account.get('name')} is not an XC account")

        account_name = target_account.get('name')
        server_url = target_account.get('server_url', '').rstrip('/')
        username = target_account.get('username')
        password = target_account.get('password')

        if not all([server_url, username, password]):
            raise ValueError(f"Account {account_name} is missing required credentials")

        logger.info(f"Starting import from account '{account_name}'")
        if progress_callback:
            progress_callback(f"🔄 Starting import from account: {account_name}")

        # Get all channels and streams (refresh to ensure latest data)
        if progress_callback:
            progress_callback("📡 Fetching channels and streams...")

        channels = self.client._cache.get('channels') or self.client.get_channels()
        all_streams = self.client._cache.get('streams') or self.client.get_streams()

        # Build stream URL to ID lookup for fast access
        stream_url_to_id = {stream.get('url'): stream.get('id') for stream in all_streams if stream.get('url')}

        logger.info(f"Built lookup table with {len(stream_url_to_id)} streams")

        # Statistics
        stats = {
            'total_channels_in_mapping': len(mapping_data.get('mappings', [])),
            'channels_found': 0,
            'channels_updated': 0,
            'channels_skipped': 0,
            'total_streams_added': 0,
            'streams_not_found': 0,
            'errors': []
        }

        # Process each channel in mapping
        for mapping_entry in mapping_data.get('mappings', []):
            channel_name = mapping_entry.get('channel_name')
            stream_identifiers = mapping_entry.get('streams', [])

            if not channel_name or not stream_identifiers:
                continue

            if progress_callback:
                progress_callback(f"\n🔍 Processing channel: {channel_name}")

            # Find matching channel in Dispatcharr
            channel = next(
                (ch for ch in channels if ch.get('name', '').lower() == channel_name.lower()),
                None
            )

            if not channel:
                logger.warning(f"Channel '{channel_name}' not found in Dispatcharr")
                if progress_callback:
                    progress_callback(f"   ⚠️  Channel not found, skipping")
                stats['channels_skipped'] += 1
                continue

            stats['channels_found'] += 1
            channel_id = channel.get('id')

            # Get current stream IDs for this channel (preserve order!)
            current_streams = channel.get('streams', [])
            current_stream_ids = [
                s.get('id') if isinstance(s, dict) else s
                for s in current_streams
            ]

            # Find and add new streams
            new_stream_ids = []
            streams_found_count = 0

            for stream_identifier in stream_identifiers:
                # Construct stream URL
                stream_url = f"{server_url}/live/{username}/{password}/{stream_identifier}"

                # Look up stream ID
                stream_id = stream_url_to_id.get(stream_url)

                if stream_id:
                    # Check if already in channel
                    if stream_id not in current_stream_ids:
                        new_stream_ids.append(stream_id)
                        streams_found_count += 1
                else:
                    stats['streams_not_found'] += 1
                    logger.debug(f"Stream not found: {stream_identifier}")

            if new_stream_ids:
                # Update channel with new streams (append to end, preserving order)
                updated_stream_ids = current_stream_ids + new_stream_ids

                try:
                    payload = {
                        'id': channel_id,
                        'streams': updated_stream_ids
                    }

                    self.client.update_channel(channel_id, payload)

                    stats['channels_updated'] += 1
                    stats['total_streams_added'] += len(new_stream_ids)

                    logger.info(
                        f"Updated channel '{channel_name}': added {len(new_stream_ids)} streams "
                        f"(total now: {len(updated_stream_ids)})"
                    )

                    if progress_callback:
                        progress_callback(
                            f"✅ Updated channel '{channel_name}': added {len(new_stream_ids)} streams "
                            f"(total now: {len(updated_stream_ids)})"
                        )

                except Exception as e:
                    error_msg = f"Failed to update channel '{channel_name}': {e}"
                    logger.error(error_msg)
                    stats['errors'].append(error_msg)

                    if progress_callback:
                        progress_callback(f"   ❌ Error: {e}")
            else:
                if progress_callback:
                    progress_callback(
                        f"   ℹ️  No new streams to add "
                        f"(0 found out of {len(stream_identifiers)})"
                    )
                stats['channels_skipped'] += 1

        # Summary
        logger.info(f"Import complete: {stats}")

        if progress_callback:
            progress_callback("\n" + "=" * 60)
            progress_callback("📊 Import Summary:")
            progress_callback(f"   Channels in mapping: {stats['total_channels_in_mapping']}")
            progress_callback(f"   Channels found: {stats['channels_found']}")
            progress_callback(f"   Channels updated: {stats['channels_updated']}")
            progress_callback(f"   Channels skipped: {stats['channels_skipped']}")
            progress_callback(f"   Total streams added: {stats['total_streams_added']}")
            progress_callback(f"   Streams not found: {stats['streams_not_found']}")

            if stats['errors']:
                progress_callback(f"\n⚠️  Errors: {len(stats['errors'])}")
                for error in stats['errors'][:5]:  # Show first 5 errors
                    progress_callback(f"   - {error}")

            progress_callback("=" * 60)

        return stats


# Backward compatibility functions
def check_channel_streams(service: DispatcharrService, channel_name: str) -> Optional[Dict[str, Any]]:
    """
    Backward compatible function to check channel streams

    Args:
        service: DispatcharrService instance
        channel_name: Name of channel to check

    Returns:
        Channel data with test results
    """
    return asyncio.run(service.test_channel_streams(channel_name))


def reorder_channel_streams_based_on_test(
    service: DispatcharrService,
    channel_name: str
) -> Optional[Dict[str, Any]]:
    """
    Backward compatible function to reorder channel streams

    Args:
        service: DispatcharrService instance
        channel_name: Name of channel to reorder

    Returns:
        Updated channel data
    """
    return asyncio.run(service.reorder_channel_streams(channel_name))
